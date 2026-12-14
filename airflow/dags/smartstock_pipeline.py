"""Run the finite SmartStock batch-to-forecast pipeline with DockerOperator."""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


PROJECT_DIR = os.getenv("SMARTSTOCK_PROJECT_DIR", "/home/archer/projects/smartstock-ai-release")
SPARK_IMAGE = "smartstock-spark:4.0.1-delta4.0.0"
NETWORK = os.getenv("SMARTSTOCK_DOCKER_NETWORK", "smartstock-ai_default")
PUBLISH_BI = os.getenv("SMARTSTOCK_AIRFLOW_PUBLISH_BI", "false").lower() == "true"
TRACE = "/opt/smartstock/scripts/trace_airflow_stage.py"
STAGE_CONTEXT = {"SMARTSTOCK_RUN_ID": "{{ run_id }}", "SMARTSTOCK_ATTEMPT": "{{ ti.try_number }}"}

COMMON_MOUNTS = [
    Mount(source=f"{PROJECT_DIR}/src", target="/opt/smartstock/src", type="bind", read_only=True),
    Mount(source=f"{PROJECT_DIR}/scripts", target="/opt/smartstock/scripts", type="bind", read_only=True),
    Mount(source=f"{PROJECT_DIR}/data", target="/opt/smartstock/data", type="bind"),
]


def spark_job(task_id: str, script: str, *args: str, mlflow: bool = False,
              private_environment: dict | None = None) -> DockerOperator:
    command = [
        TRACE, task_id, "/opt/spark/bin/spark-submit",
        "--master", "spark://spark-master:7077",
        "--conf", "spark.jars.ivy=/tmp/spark-home/.ivy2.5.2/cache",
        "--packages", "io.delta:delta-spark_2.13:4.0.0",
        "--repositories", "https://repo.maven.apache.org/maven2",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--conf", "spark.driver.memory=2g",
        "--conf", "spark.executor.memory=3g",
        "--conf", "spark.executor.cores=4",
        script if script.startswith("/") else f"/opt/smartstock/src/{script}",
        *args,
    ]
    environment = {
        "HOME": "/tmp/spark-home", "SPARK_MASTER": "spark://spark-master:7077",
        **STAGE_CONTEXT,
        "SMARTSTOCK_MAX_INVALID_ROWS": "{{ dag_run.conf.get('max_invalid_rows', -1) }}",
        "SMARTSTOCK_CODE_REVISION": os.getenv("SMARTSTOCK_CODE_REVISION", "unavailable"),
    }
    if mlflow:
        environment["MLFLOW_TRACKING_URI"] = "http://mlflow-server:5000"
    return DockerOperator(
        task_id=task_id,
        image=SPARK_IMAGE,
        command=command,
        entrypoint=["python3"],
        docker_url="unix://var/run/docker.sock",
        network_mode=NETWORK,
        mounts=COMMON_MOUNTS,
        mount_tmp_dir=False,
        environment=environment,
        private_environment=private_environment,
        mem_limit="4g",
        auto_remove="success",
        docker_conn_id=None,
    )


with DAG(
    dag_id="smartstock_finite_pipeline",
    description="Bounded M5 ingest, quality, Gold features, and chronological forecasting.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    tags=["smartstock", "spark", "m5"],
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1),
                  "execution_timeout": timedelta(minutes=15)},
) as dag:
    preflight = DockerOperator(
        task_id="check_m5_sources",
        image=SPARK_IMAGE,
        entrypoint=["python3"],
        command=[TRACE, "check_m5_sources", "/bin/sh", "-ec", "for f in calendar.csv sell_prices.csv sales_train_validation.csv; "
                 "do test -s /opt/smartstock/data/raw/m5/\"$f\"; done; echo 'M5 sources ready'"],
        docker_url="unix://var/run/docker.sock",
        network_mode=NETWORK,
        mounts=COMMON_MOUNTS,
        environment=STAGE_CONTEXT,
        mount_tmp_dir=False,
        auto_remove="success",
        docker_conn_id=None,
    )
    ingest = spark_job("m5_to_bronze", "smartstock/ingestion/m5_to_bronze.py")
    bronze_audit = spark_job("audit_bronze", "smartstock/gold/audit_stages.py", "bronze")
    quality = spark_job("quality_and_silver", "smartstock/quality/bronze_to_silver.py")
    reconcile = spark_job("audit_reconciliation", "smartstock/gold/audit_stages.py", "reconciliation")
    gold = spark_job("build_gold", "smartstock/gold/build_gold.py", "--stage", "warehouse")
    features = spark_job("build_features", "smartstock/gold/build_gold.py", "--stage", "features")
    forecast = spark_job("train_forecast", "smartstock/ml/train_forecast.py", mlflow=True)
    stock = spark_job("publish_replenishment", "smartstock/gold/replenishment.py")
    audit = spark_job("audit_publication", "smartstock/gold/audit.py")

    preflight >> ingest >> bronze_audit >> quality >> reconcile >> gold >> features >> forecast >> stock >> audit
    stages = [preflight, ingest, bronze_audit, quality, reconcile, gold, features, forecast, stock, audit]
    if PUBLISH_BI:
        publish = spark_job("publish_superset", "/opt/smartstock/scripts/publish_bi.py",
                            private_environment={name: os.environ[name] for name in
                                                 ("SMARTSTOCK_BI_PASSWORD", "SMARTSTOCK_BI_READER_PASSWORD")})
        audit >> publish
        stages.append(publish)
    finalize = DockerOperator(
        task_id="finalize_business_report",
        image=SPARK_IMAGE,
        entrypoint=["python3"],
        command=["/opt/smartstock/scripts/finalize_airflow_run.py"],
        docker_url="unix://var/run/docker.sock",
        network_mode=NETWORK,
        mounts=COMMON_MOUNTS,
        mount_tmp_dir=False,
        auto_remove="success",
        docker_conn_id=None,
        environment={"SMARTSTOCK_RUN_ID": "{{ run_id }}",
                     "SMARTSTOCK_EXPECTED_TASKS": ",".join(task.task_id for task in stages)},
    )
    stages[-1] >> finalize


with DAG(
    dag_id="smartstock_m5_benchmark",
    description="Rolling-origin 28-day benchmark on the complete M5 hierarchy.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"revision": os.getenv("SMARTSTOCK_CODE_REVISION", "unavailable")},
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1),
                  "execution_timeout": timedelta(minutes=20)},
) as benchmark_dag:
    experiment = DockerOperator(
        task_id="rolling_backtest",
        image=SPARK_IMAGE,
        entrypoint=["python3"],
        command=[
            "/opt/smartstock/scripts/benchmark_m5.py",
            "--archive", "/opt/smartstock/data/experiments/input/m5.zip",
            "--output", "/opt/smartstock/data/experiments/m5-{{ run_id | replace(':', '-') }}-{{ ti.try_number }}",
            "--revision", "{{ dag_run.conf.get('code_revision', params.revision) }}",
        ],
        docker_url="unix://var/run/docker.sock", network_mode=NETWORK, mounts=COMMON_MOUNTS,
        mount_tmp_dir=False, auto_remove="success", mem_limit="4g", docker_conn_id=None,
        environment={"OMP_NUM_THREADS": "4", "OPENBLAS_NUM_THREADS": "4"},
    )
    register = DockerOperator(
        task_id="register_benchmark_model",
        image=SPARK_IMAGE,
        entrypoint=["python3"],
        command=["/opt/smartstock/scripts/register_m5.py",
                 "{{ ti.xcom_pull(task_ids='rolling_backtest') }}", "--airflow-run-id", "{{ run_id }}"],
        docker_url="unix://var/run/docker.sock", network_mode=NETWORK, mounts=COMMON_MOUNTS,
        mount_tmp_dir=False, auto_remove="success", mem_limit="1g", docker_conn_id=None,
        environment={"MLFLOW_TRACKING_URI": "http://mlflow-server:5000"},
    )
    experiment >> register
