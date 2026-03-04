import sys
import os 
from pyspark.sql import SparkSession
from pyspark.sql import functions

def main():
    jdbc_url = sys.argv[1]
    year = sys.argv[2] 

    # ЗАБИРАЕМ СЕКРЕТЫ ИЗ ОКРУЖЕНИЯ (передается через Airflow env_vars)
    db_user = os.environ.get("DB_USER")
    db_pass = os.environ.get("DB_PASS")

    spark = SparkSession.builder \
        .appName(f"app_load_covid_raw_{year}") \
        .getOrCreate()

    file_path = f"/usr/local/airflow/data/raw_{year}.csv"
    file_name = f"raw_{year}.csv"

    df = spark.read.format("csv") \
        .option("header", "true") \
        .option("sep", ";") \
        .option("inferSchema", "true") \
        .load(file_path)

    new_columns = [c.replace("/", "_").lower() for c in df.columns]
    df = df.toDF(*new_columns)

    df = df.withColumn("load_timestamp", functions.current_timestamp())\
        .withColumn("source_file", functions.lit(file_name))

    # Используем переменные, полученные из окружения
    df.write.format("jdbc") \
        .option("url", jdbc_url) \
        .option("dbtable", f"raw.raw_{year}") \
        .option("user", db_user) \
        .option("password", db_pass) \
        .option("driver", "org.postgresql.Driver") \
        .mode("overwrite") \
        .save()

    print(f"Таблица за {year} год успешно создана - raw.raw_{year}")
    spark.stop()

if __name__ == "__main__":
    main()
 