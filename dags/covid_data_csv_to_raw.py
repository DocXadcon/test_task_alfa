import os
import re
from airflow import DAG
import pendulum
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.hooks.base import BaseHook
import datetime


try:
    conn = BaseHook.get_connection('postgres_default')
    # Создаю JDBC URL для Spark
    jdbc_uri = f"jdbc:postgresql://{conn.host}:{conn.port}/{conn.schema}"
    db_user = conn.login
    db_pass = conn.password
except:
    # Создаю заглушку
    jdbc_uri = "jdbc:postgresql://postgres:5432/postgres"
    db_user = "airflow"
    db_pass = "airflow"


with DAG(
    dag_id='covid_data_csv_to_raw',
    schedule_interval=None,
    max_active_runs=1,
    start_date=pendulum.yesterday(tz="Europe/Moscow"),
    catchup=False,
    tags=['covid', 'raw', 'spark'],
    dagrun_timeout=datetime.timedelta(minutes=60),
) as dag:

    data_path = '/usr/local/airflow/data'
    years = []
 
    if os.path.exists(data_path):
        # Регулярное выражение вытащит цифры из названий типа raw_2020.csv
        for filename in os.listdir(data_path):
            match = re.search(r'raw_(\d{4})\.csv', filename)
            if match:
                years.append(match.group(1))

    for year in sorted(years):
        load_task = SparkSubmitOperator(
            task_id=f'load_raw_{year}',
            application='/usr/local/airflow/dags/spark_scripts/load_csv_to_raw.py',
            conn_id='spark_default',
            application_args=[
                jdbc_uri,
                year
            ],
            # ПЕРЕДАЮ СЕКРЕТЫ БЕЗОПАСНО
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
 