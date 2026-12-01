"""Runtime configuration for the Feature Retrieval API.

All values are overridable via ``FRA_``-prefixed environment variables so the same
image runs locally and in the cluster. Secrets (Postgres/Redis credentials) are NOT
defined here — they are consumed by Feast's ``feature_store.yaml`` through its own
``${VAR}`` expansion and injected from k8s Secrets at deploy time.
"""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Feature Retrieval API settings (env-overridable, prefix ``FRA_``)."""

    model_config = SettingsConfigDict(env_prefix="FRA_", env_file=".env", extra="ignore")

    #: Path to the baked Feast feature repo (feature_store.yaml + definitions.py).
    feast_repo_path: str = "feature_repo"
    #: Feature view holding the online features to serve.
    feature_view: str = "customer_total_orders_90d"
    #: Feature names within the view, in the order the inference model expects them.
    features: list[str] = ["total_orders_90d", "total_amount_90d"]
    #: Entity join key (matches the Feast entity + gold tables).
    entity_key: str = "customer_id"

    #: ML inference engine (KServe) predict URL. If unset, /predict returns features
    #: only with ``inference_available=false`` (graceful degradation before serving).
    inference_url: str | None = None
    #: Per-request timeout (seconds) for the inference call.
    inference_timeout_s: float = 2.0

    @property
    def feature_refs(self) -> list[str]:
        """Feast feature references (``view:feature``) in model input order."""
        return [f"{self.feature_view}:{name}" for name in self.features]


@lru_cache
def get_settings() -> Settings:
    """Return a cached Settings instance (built once per process)."""
    return Settings()
