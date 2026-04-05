"""
DAG : hadoop_logs_etl_pipeline
────────────────────────────────────────────────────────────────────────────────
Orchestrates the Scala/Spark ETL that parses Hadoop logs, joins anomaly labels,
computes per‑job KPIs, and writes enriched Parquet datasets.

Trigger : daily (manual trigger recommended during development)
Operator: SparkSubmitOperator → submits the fat JAR to spark-master:7077
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# ── Default arguments (best‑practice: retries + exponential backoff) ─────────
default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "email_on_failure": False,
    "email_on_retry": False,
}

# ── Data paths — shared /data volume between Airflow & Spark containers ──────
LOGS_PATH   = "/data/input/Hadoop_2k.log"
LABELS_PATH = "/data/input/abnormal_label.txt"
OUT_LOGS    = "/data/output/logs_enriched"
OUT_KPIS    = "/data/output/kpis_by_job"

# ── JAR path — built with `sbt assembly`, copied into ./jars/ ────────────────
JAR_PATH = "/opt/airflow/jars/hadoop-logs-etl-assembly-1.0.jar"

# ══════════════════════════════════════════════════════════════════════════════
#  DAG definition
# ══════════════════════════════════════════════════════════════════════════════
with DAG(
    dag_id="hadoop_logs_etl_pipeline",
    default_args=default_args,
    description="ETL : parsing + jointure + KPIs sur logs Hadoop (Scala/Spark)",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["etl", "spark", "scala", "hadoop-logs"],
) as dag:

    # ── Spark Submit — runs com.minietl.EtlJob on the Spark cluster ──────────
    run_etl = SparkSubmitOperator(
        task_id="run_hadoop_logs_etl",

        # ── JAR & entry point ────────────────────────────────────────────────
        application=JAR_PATH,
        java_class="com.minietl.EtlJob",
        conn_id="spark_default",

        # ── The 4 data paths passed to main(args: Array[String]) ─────────────
        # Order must match EtlJob.scala:
        #   args(0) = logsPath
        #   args(1) = labelsPath
        #   args(2) = outputLogs   (Parquet — enriched logs)
        #   args(3) = outputKpis   (Parquet — KPI aggregates)
        application_args=[
            LOGS_PATH,      # → args(0)
            LABELS_PATH,    # → args(1)
            OUT_LOGS,       # → args(2)
            OUT_KPIS,       # → args(3)
        ],

        # ── Spark runtime configuration ──────────────────────────────────────
        conf={
            "spark.master": "spark://spark-master:7077",
            "spark.driver.memory": "512m",
            "spark.executor.memory": "1g",
            "spark.executor.cores": "1",
            "spark.sql.shuffle.partitions": "8",
            # Kryo serializer — better performance on large DataFrames
            "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        },

        # ── Job naming (templated with execution date) ───────────────────────
        name="hadoop_logs_etl_{{ ds }}",
        verbose=True,

        # ── Timeout: fail the task if Spark runs longer than 30 min ──────────
        execution_timeout=timedelta(minutes=30),
    )

    # Single-task DAG — no upstream/downstream wiring needed
    run_etl
