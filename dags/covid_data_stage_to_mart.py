import pendulum
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.hooks.base import BaseHook
import datetime

try:
    conn = BaseHook.get_connection('postgres_default')
    jdbc_uri = f"jdbc:postgresql://{conn.host}:{conn.port}/{conn.schema}"
    db_user = conn.login
    db_pass = conn.password
except:
    jdbc_uri = "jdbc:postgresql://postgres:5432/postgres"
    db_user = "airflow"
    db_pass = "airflow"

with DAG(
    dag_id='covid_data_stage_to_mart',
    schedule_interval=None,
    max_active_runs=1,
    start_date=pendulum.yesterday(tz="Europe/Moscow"),
    catchup=False,
    tags=['covid', 'mart', 'spark'],
    dagrun_timeout=datetime.timedelta(minutes=60),
) as dag:

    transform_task = SparkSubmitOperator(
        task_id='load_stage_to_mart',
        application='/usr/local/airflow/dags/spark_scripts/load_stage_to_mart.py',
        conn_id='spark_default',
        application_args=[jdbc_uri],
        env_vars={
            "DB_USER": db_user,
            "DB_PASS": db_pass
        },
        jars="/opt/spark/jars/postgresql-42.7.0.jar",
        driver_class_path="/opt/spark/jars/postgresql-42.7.0.jar",
        conf={
            "spark.driver.extraClassPath": "/opt/spark/jars/postgresql-42.7.0.jar",
            "spark.executor.extraClassPath": "/opt/spark/jars/postgresql-42.7.0.jar"
        }
    )
 