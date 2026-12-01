"""Create the fraud InferenceService using the KServe Python SDK.

Best-practice, declarative serving: instead of hand-written YAML this builds a typed
``V1beta1InferenceService`` with the KServe SDK and applies it via ``KServeClient``.

Two predictor styles are supported (RawDeployment mode either way, so no Knative/Istio):

* **built-in runtime** (``--model-format``): the storage-initializer pulls the model from
  ``--storage-uri`` and a stock ServingRuntime (e.g. xgboost) serves it.
* **custom container** (``--container-image``): our own KServe ``Model`` server image that
  loads the model THROUGH the MLflow registry by version/alias (``INF_*`` env), so the
  served version is a config/alias change — no re-publish. Exposes the KServe v1 protocol
  at ``/v1/models/<name>:predict`` returning ``{"predictions": [P(fraud), ...]}``.
"""

from __future__ import annotations

import argparse

from kserve import (
    KServeClient,
    V1beta1InferenceService,
    V1beta1InferenceServiceSpec,
    V1beta1ModelFormat,
    V1beta1ModelSpec,
    V1beta1PredictorSpec,
    constants,
)
from kubernetes import client as k8s
from kubernetes.client.rest import ApiException


def build_custom_isvc(
    name: str,
    namespace: str,
    container_image: str,
    tracking_uri: str,
    registry_name: str,
    model_version: str | None = None,
    model_alias: str | None = None,
) -> V1beta1InferenceService:
    """Build a custom-container InferenceService (loads the model via MLflow).

    The container runs our ``inference_predictor`` KServe model server; ``--model_name``
    sets the v1 URL path and ``INF_*`` env vars select which registry version to load.
    """
    env = [
        k8s.V1EnvVar(name="INF_MLFLOW_TRACKING_URI", value=tracking_uri),
        k8s.V1EnvVar(name="INF_MODEL_REGISTRY_NAME", value=registry_name),
    ]
    if model_alias:
        env.append(k8s.V1EnvVar(name="INF_MODEL_ALIAS", value=model_alias))
    elif model_version:
        env.append(k8s.V1EnvVar(name="INF_MODEL_VERSION", value=model_version))

    container = k8s.V1Container(
        name="kserve-container",
        image=container_image,
        image_pull_policy="IfNotPresent",
        args=["--model_name", name, "--http_port", "8080", "--workers", "1"],
        ports=[k8s.V1ContainerPort(container_port=8080, protocol="TCP")],
        env=env,
        resources=k8s.V1ResourceRequirements(
            requests={"cpu": "200m", "memory": "512Mi"},
            limits={"cpu": "2", "memory": "2Gi"},
        ),
    )
    return V1beta1InferenceService(
        api_version=constants.KSERVE_V1BETA1,
        kind=constants.KSERVE_KIND,
        metadata=k8s.V1ObjectMeta(
            name=name,
            namespace=namespace,
            annotations={"serving.kserve.io/deploymentMode": "RawDeployment"},
        ),
        spec=V1beta1InferenceServiceSpec(
            predictor=V1beta1PredictorSpec(min_replicas=1, containers=[container])
        ),
    )


def build_isvc(
    name: str,
    namespace: str,
    storage_uri: str,
    service_account: str,
    model_format: str = "xgboost",
    protocol_version: str = "v1",
) -> V1beta1InferenceService:
    """Build the typed InferenceService object (RawDeployment).

    ``model_format``/``protocol_version`` select the runtime:
      * ``xgboost`` + ``v1`` -> KServe xgbserver, serves the raw booster (model.bst),
        returns probabilities via ``{"predictions": [...]}`` (matches the Feature API client).
      * ``mlflow`` + ``v2`` -> MLServer's mlflow runtime, serves the MLflow model dir
        directly (no publish step), Open Inference Protocol ``/v2/.../infer``. For a
        classifier the pyfunc returns labels, not probabilities.
    """
    return V1beta1InferenceService(
        api_version=constants.KSERVE_V1BETA1,
        kind=constants.KSERVE_KIND,
        metadata=k8s.V1ObjectMeta(
            name=name,
            namespace=namespace,
            annotations={"serving.kserve.io/deploymentMode": "RawDeployment"},
        ),
        spec=V1beta1InferenceServiceSpec(
            predictor=V1beta1PredictorSpec(
                service_account_name=service_account,
                min_replicas=1,
                model=V1beta1ModelSpec(
                    model_format=V1beta1ModelFormat(name=model_format),
                    storage_uri=storage_uri,
                    protocol_version=protocol_version,
                ),
            )
        ),
    )


def main() -> None:
    """Create or replace the InferenceService and wait for it to become ready."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", default="fraud-xgboost")
    parser.add_argument("--namespace", default="ml-serving")
    parser.add_argument("--storage-uri", default="s3://mlflow/kserve/fraud-xgboost")
    parser.add_argument("--service-account", default="kserve-sa")
    parser.add_argument("--model-format", default="xgboost")
    parser.add_argument("--protocol-version", default="v1")
    # Custom-container mode (loads the model via MLflow); set --container-image to enable.
    parser.add_argument("--container-image", default=None)
    parser.add_argument(
        "--mlflow-tracking-uri",
        default="http://mlflow.ml-serving.svc.cluster.local:5000",
    )
    parser.add_argument("--model-registry-name", default="fraud-xgboost")
    parser.add_argument("--model-version", default=None)
    parser.add_argument("--model-alias", default=None)
    args = parser.parse_args()

    if args.container_image:
        isvc = build_custom_isvc(
            args.name,
            args.namespace,
            container_image=args.container_image,
            tracking_uri=args.mlflow_tracking_uri,
            registry_name=args.model_registry_name,
            model_version=args.model_version,
            model_alias=args.model_alias,
        )
    else:
        isvc = build_isvc(
            args.name,
            args.namespace,
            args.storage_uri,
            args.service_account,
            model_format=args.model_format,
            protocol_version=args.protocol_version,
        )
    kc = KServeClient()

    try:
        kc.get(args.name, namespace=args.namespace)
        print(f"[isvc] {args.name} exists -> replacing")
        kc.replace(args.name, isvc, namespace=args.namespace)
    except (ApiException, RuntimeError):
        print(f"[isvc] creating {args.name}")
        kc.create(isvc, namespace=args.namespace)

    print("[isvc] waiting for readiness ...")
    kc.wait_isvc_ready(args.name, namespace=args.namespace, timeout_seconds=600)
    print(f"[isvc] {args.name} is READY")


if __name__ == "__main__":
    main()
