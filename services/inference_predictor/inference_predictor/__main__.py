"""Entrypoint: start the KServe ModelServer hosting the fraud predictor.

Run as ``python -m inference_predictor --model_name fraud-predictor --http_port 8080``.
The ``--model_name`` maps to the KServe v1 URL path
``/v1/models/<model_name>:predict``; model-selection config comes from ``INF_`` env
vars (see :mod:`inference_predictor.config`).
"""

from kserve import ModelServer, model_server

from .config import get_config
from .model import FraudPredictor


def main() -> None:
    """Parse KServe server args, load the model, and start serving."""
    args, _ = model_server.parser.parse_known_args()
    model = FraudPredictor(args.model_name, get_config())
    model.load()
    ModelServer().start([model])


if __name__ == "__main__":
    main()
