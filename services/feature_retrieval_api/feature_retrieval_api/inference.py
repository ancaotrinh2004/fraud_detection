"""Async client for the ML inference engine (KServe).

Sends the retrieved feature vector to the inference engine using the KServe v1
predict protocol (``{"instances": [[...]]}``) and returns the fraud probability.
When no inference URL is configured the client is a no-op returning ``None`` so the
Feature Retrieval API degrades gracefully before the serving stack exists.
"""

import httpx


class InferenceClient:
    """Post a feature vector to the inference engine and parse the prediction."""

    def __init__(
        self,
        url: str | None,
        feature_order: list[str],
        timeout_s: float = 2.0,
    ) -> None:
        """Configure the client.

        Args:
            url: KServe predict URL, or None to disable inference calls.
            feature_order: Feature names in the exact order the model expects.
            timeout_s: Per-request timeout in seconds.
        """
        self._url = url
        self._feature_order = feature_order
        self._timeout_s = timeout_s

    @property
    def enabled(self) -> bool:
        """True when an inference URL is configured."""
        return bool(self._url)

    async def predict(self, features: dict[str, float | int | None]) -> float | None:
        """Return the fraud probability for a feature dict, or None if unavailable.

        Args:
            features: Feature-name -> value mapping (must cover ``feature_order``).

        Returns:
            The model's probability as a float, or None when inference is disabled
            or any feature required by the model is missing.
        """
        if not self._url:
            return None
        if any(features.get(name) is None for name in self._feature_order):
            return None

        instance = [features[name] for name in self._feature_order]
        payload = {"instances": [instance]}
        async with httpx.AsyncClient(timeout=self._timeout_s) as client:
            resp = await client.post(self._url, json=payload)
            resp.raise_for_status()
            data = resp.json()
        return float(data["predictions"][0])
