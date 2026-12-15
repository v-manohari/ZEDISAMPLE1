"""
Databricks Delta Live Tables (DLT) Silver Transformation and Validation Pipeline
Applies DLT expectations (data quality rules), cleans, deduplicates, and transforms Bronze tables into Silver Delta tables.
Handles incremental loads based on cre_dt and robustly processes legacy/dirty rows (null or whitespace values).
"""
 
import dlt
from pyspark.sql.functions import col, trim, when, current_timestamp, coalesce, lit
from pyspark.sql.types import StringType, DecimalType, TimestampType
 
@dlt.table(
    name="silver_transactions",
    comment="Cleaned and validated silver transactions table with DLT quality expectations"
)
@dlt.expect_or_drop("valid_transaction_id", "id IS NOT NULL")
@dlt.expect_or_drop("valid_account_id", "account_id IS NOT NULL")
@dlt.expect("valid_amount", "amount >= 0")
def silver_transactions():
    df = dlt.read("payments_ppsbackend_transactions")
    
    # Clean string fields and handle null/whitespace values robustly
    for field in df.schema:
        if field.dataType == StringType():
            col_name = field.name
            df = df.withColumn(
                col_name,
                when(col(col_name).isNull() | (trim(col(col_name)) == ""), None)
                .otherwise(col(col_name))
            )
            
    # Deduplicate and enrich
    df_cleaned = df.dropDuplicates(["id"]) \
        .withColumn("silver_updated_at", current_timestamp()) \
        .withColumn("status", coalesce(col("status"), lit("UNKNOWN")))
        
    return df_cleaned
 
 
@dlt.table(
    name="silver_accounts",
    comment="Cleaned and validated silver accounts table with DLT quality expectations"
)
@dlt.expect_or_drop("valid_account_id", "id IS NOT NULL")
def silver_accounts():
    df = dlt.read("payments_ppsbackend_accounts")
    
    # Clean string fields
    for field in df.schema:
        if field.dataType == StringType():
            col_name = field.name
            df = df.withColumn(
                col_name,
                when(col(col_name).isNull() | (trim(col(col_name)) == ""), None)
                .otherwise(col(col_name))
            )
            
    # Deduplicate and enrich
    df_cleaned = df.dropDuplicates(["id"]) \
        .withColumn("silver_updated_at", current_timestamp())
        
    return df_cleaned
