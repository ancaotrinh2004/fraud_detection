"""FastAPI services package.

Real-time Web APIs served on the Kind cluster:

- Feature-retrieval API — pulls features from the Feast online store by id and
  forwards them to the ML inference engine.
- Drift-detection API — real-time data-drift detection endpoint.

Each service owns its own tests, Dockerfile and Helm chart.
"""
