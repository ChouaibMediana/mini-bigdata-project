"""
DAG ETL Superstore : upload CSV → HDFS → Spark → validation Parquet.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _docker_exec(container_name: str, cmd: str | list[str], workdir: str | None = None) -> str:
    """Exécute une commande dans un conteneur déjà démarré (docker.sock)."""
    import docker

    client = docker.from_env()
    container = client.containers.get(container_name)

    if isinstance(cmd, str):
        command = ["bash", "-c", cmd]
    else:
        command = cmd

    exit_code, output = container.exec_run(command, workdir=workdir)
    text = output.decode("utf-8", errors="replace") if isinstance(output, bytes) else str(output)

    if exit_code != 0:
        raise RuntimeError(
            f"Échec docker exec sur '{container_name}' (code {exit_code}):\n{text}"
        )

    print(text)
    return text


def upload_to_hdfs(**_context) -> None:
    """Crée /data sur HDFS et y charge sales.csv depuis le volume monté sur le namenode."""
    _docker_exec(
        "namenode",
        "hdfs dfs -mkdir -p /data && hdfs dfs -put -f /input/sales.csv /data/sales.csv && hdfs dfs -ls /data",
    )


def spark_process_sales(**_context) -> None:
    """Lance le job PySpark via spark-submit (image locale spark:latest)."""
    _docker_exec(
        "spark-master",
        "/opt/spark/bin/spark-submit "
        "--master spark://spark-master:7077 "
        "/opt/spark/jobs/process_sales.py",
    )


def validate_output(**_context) -> None:
    """Vérifie que le résultat Parquet existe dans HDFS."""
    _docker_exec(
        "namenode",
        "hdfs dfs -test -e /processed/sales_result && hdfs dfs -ls /processed/sales_result",
    )


with DAG(
    dag_id="sales_etl",
    default_args=DEFAULT_ARGS,
    description="ETL Superstore : HDFS + Spark",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["etl", "spark", "hdfs", "superstore"],
) as dag:

    t_upload = PythonOperator(
        task_id="upload_to_hdfs",
        python_callable=upload_to_hdfs,
    )

    t_spark = PythonOperator(
        task_id="spark_process_sales",
        python_callable=spark_process_sales,
    )

    t_validate = PythonOperator(
        task_id="validate_output",
        python_callable=validate_output,
    )

    t_upload >> t_spark >> t_validate
