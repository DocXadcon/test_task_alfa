import sys
import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

def main():
    if len(sys.argv) < 2:
        sys.exit(1)

    jdbc_url = sys.argv[1]

    # ЗАБИРАЕМ ПАРАМЕТРЫ ПОДКЛЮЧЕНИЯ ИЗ ОКРУЖЕНИЯ
    db_user = os.environ.get("DB_USER")
    db_pass = os.environ.get("DB_PASS")

    spark = SparkSession.builder \
        .appName("app_covid_transform_mart") \
        .config("spark.sql.shuffle.partitions", "5") \
        .getOrCreate()

    # 1. Читаем данные из STAGE
    df_stage = spark.read.format("jdbc") \
        .option("url", jdbc_url).option("dbtable", "stage.covid_combined") \
        .option("user", db_user).option("password", db_pass) \
        .option("driver", "org.postgresql.Driver").load()

    # 2. Подготовка данных: выделяем год и месяц
    df_monthly_base = df_stage.withColumn("year", F.year("date")) \
        .withColumn("month", F.month("date"))

    # 3. Находим максимальное накопленное значение на конец каждого месяца
    df_monthly_max = df_monthly_base.groupBy(
        "country_region", "province_state", "year", "month"
    ).agg(F.max("cases_cumulative").alias("max_cases_month"))

    # 4. Считаем прирост за месяц (текущий макс - предыдущий макс)
    window_spec = Window.partitionBy("country_region", "province_state").orderBy("year", "month")

    df_mart = df_monthly_max.withColumn("prev_month_max", F.lag("max_cases_month").over(window_spec)) \
        .withColumn("monthly_deaths", F.coalesce(
            F.col("max_cases_month") - F.col("prev_month_max"), 
            F.col("max_cases_month")
        )) \
        .filter("monthly_deaths >= 0")

    # 5. Финальная агрегация (сумма по странам, годам и месяцам)
    final_mart = df_mart.groupBy("country_region", "year", "month") \
        .agg(F.sum("monthly_deaths").alias("total_deaths")) \
        .withColumn("mart_load_timestamp", F.current_timestamp()) \
        .orderBy("country_region", "year", "month")

    # 6. Запись в MART слой
    final_mart.write.format("jdbc") \
        .option("url", jdbc_url).option("dbtable", "mart.monthly_deaths") \
        .option("user", db_user).option("password", db_pass) \
        .option("driver", "org.postgresql.Driver") \
        .mode("overwrite").save()

    print("Таблица успешно создана в слое Mart")
    spark.stop()

if __name__ == "__main__":
    main()