"""
Databricks Gold Layer Business Aggregations and Reporting Datasets
Computes business-level aggregates, dimensional models, and analytics-ready datasets from Silver Delta tables.
Saves results into Gold Delta tables ready for BI consumption.
"""
 
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, count, avg, max, min, current_timestamp, to_date
 
def get_spark_session(app_name: str = "ZEDI_Gold_Aggregation") -> SparkSession:
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()
 
def generate_gold_aggregations(spark: SparkSession, catalog: str = "hive_metastore", gold_schema: str = "gold", silver_schema: str = "silver"):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {catalog}.{gold_schema}")
    
    print("Reading silver tables...")
    try:
        df_transactions = spark.read.table(f"{catalog}.{silver_schema}.silver_transactions")
        df_accounts = spark.read.table(f"{catalog}.{silver_schema}.silver_accounts")
    except Exception as e:
        print(f"Error reading silver tables (might be in DLT environment): {e}")
        # Fallback or direct table read if tables are registered
        df_transactions = spark.read.table("silver_transactions")
        df_accounts = spark.read.table("silver_accounts")
        
    print("Computing Gold Daily Transaction Summary...")
    # Ensure date representation
    if "cre_dt" in df_transactions.columns:
        df_transactions = df_transactions.withColumn("tx_date", to_date(col("cre_dt")))
    else:
        df_transactions = df_transactions.withColumn("tx_date", to_date(current_timestamp()))
        
    df_daily_summary = df_transactions.groupBy("account_id", "tx_date", "status") \
        .agg(
            count("id").alias("total_transactions"),
            sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount"),
            max("amount").alias("max_amount"),
            min("amount").alias("min_amount")
        ) \
        .withColumn("gold_updated_at", current_timestamp())
        
    gold_daily_table = f"{catalog}.{gold_schema}.gold_daily_transaction_summary"
    print(f"Writing Gold Daily Summary table: {gold_daily_table}")
    df_daily_summary.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(gold_daily_table)
        
    print("Computing Gold Account Performance...")
    df_account_perf = df_accounts.join(
        df_transactions,
        df_accounts["id"] == df_transactions["account_id"],
        "left"
    ).groupBy("id", "status") \
     .agg(
         count(df_transactions["id"]).alias("lifetime_transactions"),
         sum(coalesce(df_transactions["amount"], lit(0))).alias("lifetime_spend"),
         max(df_transactions["cre_dt"]).alias("last_transaction_date")
     ) \
     .withColumn("gold_updated_at", current_timestamp())
     
    gold_account_table = f"{catalog}.{gold_schema}.gold_account_performance"
    print(f"Writing Gold Account Performance table: {gold_account_table}")
    df_account_perf.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(gold_account_table)
        
    print("Gold layer business aggregations successfully completed.")
 
def run_gold_pipeline():
    spark = get_spark_session()
    generate_gold_aggregations(spark)
 
if __name__ == "__main__":
    run_gold_pipeline()
