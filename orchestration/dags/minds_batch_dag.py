# orchestration/dags/minds_batch_dag.py

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.dataflow import DataflowCreatePythonJobOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator


# --------------------------------------------------------------------------------
# CONFIG – replace these with your real values
# --------------------------------------------------------------------------------
GCP_PROJECT_ID = "operating-ethos-478913-u5"
GCP_REGION = "europe-west1"
TEMP_LOCATION = "gs://news-temp"

# These should point to your Python files uploaded to GCS
# (e.g. as part of CI/CD or manually)
BEHAVIORS_PY_FILE = "gs://news-scripts/beam/batch_ingest_behaviors.py"
NEWS_PY_FILE = "gs://news-scripts/beam/batch_ingest_news.py"


default_args = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="minds_batch_pipeline",
    default_args=default_args,
    description="Daily MINDsmall batch pipeline: news + behaviors + engagement aggregation",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",   # runs once a day
    catchup=False,
    max_active_runs=1,
    tags=["minds", "dataflow", "bigquery"],
) as dag:

    # -------------------------------------------------------------------------
    # Task 1: Dataflow job to load news metadata into mind_silver.dim_news
    # -------------------------------------------------------------------------
    dataflow_news = DataflowCreatePythonJobOperator(
        task_id="dataflow_load_news",
        py_file=NEWS_PY_FILE,
        location=GCP_REGION,
        project_id=GCP_PROJECT_ID,
        py_options=[],
        job_name="minds-news-{{ ds_nodash }}",
        options={
            "project": GCP_PROJECT_ID,
            "region": GCP_REGION,
            "temp_location": TEMP_LOCATION,
            # If your script reads these from PipelineOptions, you can also
            # pass extra custom options here if needed.
        },
    )

    # -------------------------------------------------------------------------
    # Task 2: Dataflow job to load behaviors into mind_silver.fact_impressions
    # -------------------------------------------------------------------------
    dataflow_behaviors = DataflowCreatePythonJobOperator(
        task_id="dataflow_load_behaviors",
        py_file=BEHAVIORS_PY_FILE,
        location=GCP_REGION,
        project_id=GCP_PROJECT_ID,
        py_options=[],
        job_name="minds-behaviors-{{ ds_nodash }}",
        options={
            "project": GCP_PROJECT_ID,
            "region": GCP_REGION,
            "temp_location": TEMP_LOCATION,
        },
    )

    # -------------------------------------------------------------------------
    # Task 3: Aggregate daily engagement into mind_gold.fact_daily_engagement
    # -------------------------------------------------------------------------
    aggregate_daily_engagement = BigQueryInsertJobOperator(
        task_id="bq_aggregate_daily_engagement",
        project_id=GCP_PROJECT_ID,
        configuration={
            "query": {
                "query": """
                    INSERT INTO `{{ params.project_id }}.mind_gold.fact_daily_engagement`
                    SELECT
                      DATE(impression_ts) AS engagement_date,
                      news_id,
                      COUNT(*) AS impressions,
                      SUM(CASE WHEN clicked THEN 1 ELSE 0 END) AS clicks,
                      SAFE_DIVIDE(
                        SUM(CASE WHEN clicked THEN 1 ELSE 0 END),
                        COUNT(*)
                      ) AS ctr
                    FROM `{{ params.project_id }}.mind_silver.fact_impressions`
                    WHERE DATE(impression_ts) = DATE_SUB(DATE('{{ ds }}'), INTERVAL 1 DAY)
                    GROUP BY engagement_date, news_id
                """,
                "useLegacySql": False,
            }
        },
        params={
            "project_id": GCP_PROJECT_ID,
        },
    )

    # Define dependency chain:
    # First load news & behaviors, then run the aggregation
    #
    # The BigQuery aggregation waits until both Dataflow jobs are done.
    #
    # If either Dataflow job fails, Airflow stops the pipeline and alerts you.
    [dataflow_news, dataflow_behaviors] >> aggregate_daily_engagement
