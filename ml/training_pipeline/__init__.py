"""ML training pipeline package.

Kubeflow Pipelines definition mirroring the training notebook: load features
from the Feast offline store (joined with the label table), split, train a
task-appropriate model (distributed), evaluate, and register the model in the
MLflow Model Registry.
"""
