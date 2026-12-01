"""Feature Retrieval Web API.

An async FastAPI service that, given a customer id, pulls the customer's features
from the Feast **online** feature store (Redis) and forwards them to the ML
inference engine (KServe), returning the fraud prediction. Feature retrieval and
prediction are exposed separately so the API is useful even before the inference
engine is deployed.
"""

__version__ = "0.1.0"
