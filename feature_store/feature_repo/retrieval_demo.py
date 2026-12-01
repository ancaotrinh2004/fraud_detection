"""Demonstrate Feast online + historical feature retrieval.

Shows the two Feast read paths against the registered
``customer_total_orders_90d`` feature view:

* **online** — low-latency read from Redis (the materialized online store), the
  path an inference service uses.
* **historical** — point-in-time-correct read from PostgreSQL (the offline
  store), the path model training uses.

Run (with the env sourced and Redis port-forwarded — see docs/feature_store.md):
    cd feature_store/feature_repo && uv run python retrieval_demo.py CUST_51314
"""

from __future__ import annotations

import sys
from datetime import datetime

import pandas as pd
from feast import FeatureStore

#: The features to fetch (feature_view:feature).
FEATURES = [
    "customer_total_orders_90d:total_orders_90d",
    "customer_total_orders_90d:total_amount_90d",
]


def main() -> None:
    """Fetch one customer's features from both the online and offline stores."""
    customer_id = sys.argv[1] if len(sys.argv) > 1 else "CUST_51314"
    store = FeatureStore(repo_path=".")

    online = store.get_online_features(
        features=FEATURES, entity_rows=[{"customer_id": customer_id}]
    ).to_dict()
    print(f"ONLINE (Redis) for {customer_id}:")
    print(f"  total_orders_90d = {online['total_orders_90d'][0]}")
    print(f"  total_amount_90d = {online['total_amount_90d'][0]}")

    entity_df = pd.DataFrame(
        {"customer_id": [customer_id], "event_timestamp": [datetime(2026, 7, 5)]}
    )
    historical = store.get_historical_features(entity_df=entity_df, features=FEATURES).to_df()
    print("HISTORICAL (Postgres, point-in-time):")
    print(historical.to_string(index=False))


if __name__ == "__main__":
    main()
