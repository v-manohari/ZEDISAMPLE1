"""
Databricks Bronze Layer Ingestion Pipeline (Lakeflow / PySpark / JDBC)
Ingests raw tables from PostgreSQL into Delta Lake Bronze tables with audit columns (cre_dt, ingestion_timestamp, source_metadata).
Handles null, blank, and whitespace legacy string values robustly.
"""
 
import os
import yaml
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, col, trim, when
from datetime import datetime
 
def load_config(config_path: str = "databricks/config/databricks_pipeline_config.yaml") -> dict:
    with open(config_path, "r") as f:
        return yaml.safe_load(f)
 
def get_spark_session(app_name: str = "ZEDI_Bronze_Ingestion") -> SparkSession:
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()
 
def ingest_table_to_bronze(spark: SparkSession, config: dict, table_config: dict):
    source_cfg = config["source"]
    target_cfg = config["target"]
    
    jdbc_url = f"jdbc:postgresql://{source_cfg['host']}:{source_cfg['port']}/{source_cfg['database']}"
    table_name = table_config["name"]
    schema_name = table_config["schema"]
    full_table_path = f"{schema_name}_{table_name}"
    
    connection_properties = {
        "user": source_cfg["user"],
        "password": source_cfg["password"],
        "driver": source_cfg.get("driver", "org.postgresql.Driver")
    }
    
    full_qualified_table = f'"{schema_name}"."{table_name}"'
    
    print(f"Reading from PostgreSQL table: {full_qualified_table} via JDBC...")
    
    # Read via Spark JDBC
    df = spark.read \
        .jdbc(url=jdbc_url, table=full_qualified_table, properties=connection_properties)
    
    # Normalize legacy/blank/whitespace string columns for robust ingestion
    for field in df.schema:
        if field.dataType.simpleString() == "string":
            col_name = field.name
            df = df.withColumn(
                col_name,
                when(col(col_name).isNull() | (trim(col(col_name)) == ""), None)
                .otherwise(col(col_name))
            )
            
    # Add audit columns
    df_bronze = df \
        .withColumn("ingestion_timestamp", current_timestamp()) \
        .withColumn("source_system", lit("postgres")) \
        .withColumn("source_table", lit(table_name))
        
    # Ensure cre_dt is present or defaulted if missing
    if "cre_dt" not in df_bronze.columns:
        df_bronze = df_bronze.withColumn("cre_dt", current_timestamp())
        
    catalog = target_cfg.get("catalog", "hive_metastore")
    bronze_schema = target_cfg.get("bronze_schema", "bronze")
    
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {catalog}.{bronze_schema}")
    target_table = f"{catalog}.{bronze_schema}.{full_table_path}"
    
    print(f"Writing Bronze Delta table to {target_table}...")
    
    df_bronze.write \
        .format("delta") \
        .mode("append") \
        .option("mergeSchema", "true") \
        .saveAsTable(target_table)
        
    print(f"Successfully ingested {table_name} into Bronze table {target_table}")
 
def run_bronze_pipeline():
    config = load_config()
    spark = get_spark_session()
    
    for tbl in config["tables"]:
        ingest_table_to_bronze(spark, config, tbl)
 
if __name__ == "__main__":
    run_bronze_pipeline()
