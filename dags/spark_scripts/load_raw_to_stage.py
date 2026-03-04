import sys
import os 
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def main():
    if len(sys.argv) < 2:
        sys.exit(1)
    
    jdbc_url = sys.argv[1]

    # ЗАБИРАЕМ СЕКРЕТЫ ИЗ ОКРУЖЕНИЯ
    db_user = os.environ.get("DB_USER")
    db_pass = os.environ.get("DB_PASS")

    spark = SparkSession.builder \
        .appName("app_covid_transform_stage") \
        .config("spark.sql.shuffle.partitions", "10") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()

    # 1. Динамический поиск таблиц в RAW
    tables_query = "(SELECT table_name FROM information_schema.tables WHERE table_schema = 'raw' AND table_name LIKE 'raw_%') as t"
    raw_tables_df = spark.read.format("jdbc") \
                  .option("url", jdbc_url).option("dbtable", tables_query) \
                  .option("user", db_user).option("password", db_pass) \
                  .option("driver", "org.postgresql.Driver").load()
    
    raw_tables = [row['table_name'] for row in raw_tables_df.collect()]

    if not raw_tables:
        print("Подходяших таблиц-источников не найдено.")
        return

    full_df = None
    for table in sorted(raw_tables):
        df = spark.read.format("jdbc") \
            .option("url", jdbc_url).option("dbtable", f"raw.{table}") \
            .option("user", db_user).option("password", db_pass) \
            .option("driver", "org.postgresql.Driver").load()
        
        clean_cols = [c.replace(".", "_").replace("/", "_") for c in df.columns]
        df = df.toDF(*clean_cols)
        full_df = df if full_df is None else full_df.unionByName(df, allowMissingColumns=True)

    # 2. Подготовка к Unpivot
    metadata_cols = ['country_region', 'province_state', 'load_timestamp', 'source_file']
    date_cols = [c for c in full_df.columns if c not in metadata_cols]

    full_df = full_df.select(
        *[F.col(c) for c in metadata_cols],
        *[F.col(c).cast("string").alias(c) for c in date_cols]
    )

    stack_expr = f"stack({len(date_cols)}, " + \
                 ", ".join([f"'{c}', `{c}`" for c in date_cols]) + \
                 ") as (raw_date, cases_cumulative)"

    # 3. Трансформация и очистка
    stage_df = full_df.select(
        "country_region", "province_state", "source_file",
        F.col("load_timestamp").alias("raw_load_timestamp"),
        F.expr(stack_expr)
    )

    final_stage_df = stage_df.withColumn("date", F.coalesce(
        F.to_date("raw_date", "dd_MM_yyyy"),
        F.to_date("raw_date", "M_d_yy"),
        F.to_date("raw_date", "MM_dd_yyyy"),
        F.to_date("raw_date", "M_d_yyyy")
    )) \
    .withColumn("cases_clean", F.regexp_replace("cases_cumulative", r"[^\d]", "")) \
    .withColumn("cases_final", F.col("cases_clean").cast("long")) \
    .withColumn("file_year", F.regexp_extract("source_file", r"(\d{4})", 1))

    result_df = final_stage_df.filter(
        (F.year("date").cast("string") == F.col("file_year")) & 
        (F.col("date").isNotNull())
    ).select(
        "country_region", "province_state", "date",
        F.col("cases_final").alias("cases_cumulative"),
        "source_file", "raw_load_timestamp",
        F.current_timestamp().alias("stage_load_timestamp")
    )

    # 4. Запись
    result_df.write.format("jdbc") \
        .option("url", jdbc_url).option("dbtable", "stage.covid_combined") \
        .option("user", db_user).option("password", db_pass) \
        .option("driver", "org.postgresql.Driver") \
        .option("batchsize", "20000") \
        .option("rewriteBatchedStatements", "true") \
        .mode("overwrite").save()

    print("Таблца успешно создана в слое Stage")
    spark.stop()

if __name__ == "__main__":
    main()
 