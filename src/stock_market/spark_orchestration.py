from __future__ import annotations

import hashlib
import logging
import os
import re
import time
from pathlib import Path
from typing import Any

import yaml
from airflow.exceptions import AirflowException, AirflowFailException
from kubernetes import client, config
from kubernetes.client.rest import ApiException

SPARK_API_GROUP = "spark.apache.org"
SPARK_API_VERSION = "v1"
SPARK_RESOURCE_PLURAL = "sparkapplications"
FAILURE_STATES = {
    "DriverEvicted",
    "DriverReadyTimedOut",
    "DriverStartTimedOut",
    "ExecutorsStartTimedOut",
    "Failed",
    "SchedulingFailure",
    "TerminatedWithoutReleaseResources",
}


def _spark_api() -> client.CustomObjectsApi:
    kubeconfig = os.environ.get("KUBECONFIG", "/opt/airflow/kubeconfig")
    if not Path(kubeconfig).is_file():
        raise AirflowException(
            f"Kubernetes config {kubeconfig} is missing. Mount the airflow-spark-submitter kubeconfig as described in README.md."
        )
    config.load_kube_config(config_file=kubeconfig, persist_config=False)
    return client.CustomObjectsApi()


def _current_state(application: dict[str, Any]) -> tuple[str, list[str], str]:
    status = application.get("status") or {}
    current = status.get("currentState") or {}
    state = current.get("currentStateSummary", "")
    message = current.get("message", "")
    # Spark Operator v1 puts stateTransitionHistory alongside currentState.
    # Older/status variants may also expose it under currentAttemptSummary.
    summary = status.get("currentAttemptSummary") or {}
    history = status.get("stateTransitionHistory") or summary.get("stateTransitionHistory") or {}
    events = history.values() if isinstance(history, dict) else history
    history_states = [
        entry.get("currentStateSummary", "")
        for entry in events
        if isinstance(entry, dict)
    ]
    return state, history_states, message


def _is_failed(application: dict[str, Any]) -> bool:
    state, history, _ = _current_state(application)
    return state in FAILURE_STATES or (
        state == "ResourceReleased" and any(item in FAILURE_STATES for item in history)
    )


def _raise_if_failed(application: dict[str, Any]) -> None:
    state, history, message = _current_state(application)
    if _is_failed(application):
        name = application.get("metadata", {}).get("name", "unknown")
        raise AirflowFailException(
            f"SparkApplication {name} ended in {state}: {message or history}"
        )


def submit_spark_application(manifest_path: str, **context: Any) -> str:

    with Path(manifest_path).open("r", encoding="utf-8") as manifest_file:
        application = yaml.safe_load(manifest_file)

    ds_nodash = context.get("ds_nodash", "manual")
    run_id = context.get("run_id", "manual")
    dag_id = getattr(context.get("dag"), "dag_id", "dag")
    run_hash = hashlib.sha256(f"{dag_id}:{run_id}".encode()).hexdigest()[:8]
    name = re.sub(r"[^a-z0-9-]", "-", f"stock-ohlcv-{ds_nodash}-{run_hash}".lower()).strip("-")[:63]
    namespace = application.get("metadata", {}).get("namespace", "default")
    application.setdefault("metadata", {})["name"] = name
    application["metadata"]["namespace"] = namespace
    application["metadata"].setdefault("labels", {})["app.kubernetes.io/managed-by"] = "airflow"

    api = _spark_api()
    get_args = {
        "group": SPARK_API_GROUP,
        "version": SPARK_API_VERSION,
        "namespace": namespace,
        "plural": SPARK_RESOURCE_PLURAL,
        "name": name,
    }
    try:
        existing = api.get_namespaced_custom_object(**get_args)
    except ApiException as error:
        if error.status != 404:
            raise AirflowException(f"Unable to inspect SparkApplication {name}: {error}") from error
    else:
        if not _is_failed(existing):
            return name
        api.delete_namespaced_custom_object(**get_args)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                api.get_namespaced_custom_object(**get_args)
            except ApiException as error:
                if error.status == 404:
                    break
                raise AirflowException(f"Unable to clear failed SparkApplication {name}: {error}") from error
            time.sleep(1)
        else:
            raise AirflowException(f"Timed out deleting failed SparkApplication {name}")

    try:
        api.create_namespaced_custom_object(
            group=SPARK_API_GROUP,
            version=SPARK_API_VERSION,
            namespace=namespace,
            plural=SPARK_RESOURCE_PLURAL,
            body=application,
        )
    except ApiException as error:
        if error.status != 409:
            raise AirflowException(f"Unable to submit SparkApplication {name}: {error}") from error
        # Another retry may have created the same run between the GET and POST.
    return name


def spark_application_succeeded(
    application_name: str, namespace: str = "default", **_context: Any
) -> bool:
    """Sensor predicate for the Apache Spark Operator's v1 status fields."""
    try:
        application = _spark_api().get_namespaced_custom_object(
            group=SPARK_API_GROUP,
            version=SPARK_API_VERSION,
            namespace=namespace,
            plural=SPARK_RESOURCE_PLURAL,
            name=application_name,
        )
    except ApiException as error:
        if error.status == 404:
            return False
        raise AirflowException(f"Unable to read SparkApplication {application_name}: {error}") from error

    state, history, message = _current_state(application)
    logging.info("SparkApplication %s state=%s history=%s", application_name, state, history)
    if state == "Succeeded" or (state == "ResourceReleased" and "Succeeded" in history):
        return True
    _raise_if_failed(application)
    return False
