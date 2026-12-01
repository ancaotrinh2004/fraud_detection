"""Runtime configuration for the Drift Detection API.

All values are overridable via ``DDA_``-prefixed environment variables so the same
image runs locally and in the cluster. The reference distribution is a baked JSON
profile (built once from the offline gold feature table, see
``scripts/build_reference_profile.py``); no live database is needed at request time.
"""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Drift Detection API settings (env-overridable, prefix ``DDA_``)."""

    model_config = SettingsConfigDict(env_prefix="DDA_", env_file=".env", extra="ignore")

    #: Path to the baked reference profile (bin edges + expected proportions).
    reference_path: str = "reference_profile.json"
    #: Features to monitor for drift (must exist in the reference profile).
    features: list[str] = ["total_orders_90d", "total_amount_90d"]

    #: PSI thresholds (industry-standard): < warn = stable, warn..alert = moderate
    #: shift, >= alert = significant drift (action required).
    psi_warn: float = 0.1
    psi_alert: float = 0.25

    #: Laplace smoothing added to each bin proportion to avoid log(0)/division by 0.
    psi_epsilon: float = 1e-6


@lru_cache
def get_settings() -> Settings:
    """Return a cached Settings instance (built once per process)."""
    return Settings()
