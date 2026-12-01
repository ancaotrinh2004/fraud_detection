"""Async wrapper around Feast online feature retrieval.

Feast's SDK is synchronous and its ``FeatureStore`` opens Postgres (registry) and
Redis (online store) connections, so we build it lazily and run every call in a
worker thread (``asyncio.to_thread``) to avoid blocking the event loop. The class is
deliberately small and dependency-injected so tests can substitute a fake without a
live Redis/Postgres.
"""

import asyncio
from typing import Any


class FeatureService:
    """Retrieve a customer's online features from the Feast online store (Redis)."""

    def __init__(self, repo_path: str, feature_refs: list[str], entity_key: str) -> None:
        """Store config; the underlying Feast store is created lazily on first use.

        Args:
            repo_path: Path to the Feast feature repo (feature_store.yaml + defs).
            feature_refs: Feast ``view:feature`` references in model input order.
            entity_key: Entity join key (e.g. ``customer_id``).
        """
        self._repo_path = repo_path
        self._feature_refs = feature_refs
        self._entity_key = entity_key
        self._store: Any | None = None

    def _get_store(self) -> Any:
        """Build (once) and return the Feast ``FeatureStore``."""
        if self._store is None:
            # Imported lazily so unit tests need not install/boot Feast.
            from feast import FeatureStore

            self._store = FeatureStore(repo_path=self._repo_path)
        return self._store

    def _get_online_sync(self, customer_id: str) -> dict[str, Any]:
        """Blocking Feast online read for one entity; returns a flat feature dict."""
        store = self._get_store()
        resp = store.get_online_features(
            features=self._feature_refs,
            entity_rows=[{self._entity_key: customer_id}],
        )
        # to_dict() maps each column -> list (one element per entity row).
        columns = resp.to_dict()
        return {name: values[0] for name, values in columns.items()}

    async def get_features(self, customer_id: str) -> tuple[dict[str, Any], bool]:
        """Return ``(features, found)`` for a customer from the online store.

        ``found`` is False when the online store has no materialized row (all
        requested feature values come back null).

        Args:
            customer_id: Customer natural key.

        Returns:
            Tuple of the feature-name -> value dict (entity key excluded) and a
            boolean indicating whether any feature value was present.
        """
        columns = await asyncio.to_thread(self._get_online_sync, customer_id)
        features = {k: v for k, v in columns.items() if k != self._entity_key}
        found = any(v is not None for v in features.values())
        return features, found

    async def ready(self) -> None:
        """Readiness probe: ensure the store is buildable + registry reachable.

        Raises whatever Feast raises if the registry/online store is unreachable,
        which the /readyz handler turns into a 503.
        """
        await asyncio.to_thread(lambda: self._get_store().list_feature_views())
