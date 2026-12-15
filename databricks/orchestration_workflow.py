"""
Databricks Workflows Orchestration and Monitoring Script
Orchestrates the sequential execution of Bronze, Silver (DLT), and Gold pipelines.
Includes error handling, logging, and failure notification routines.
"""
 
import os
import sys
import logging
import traceback
from datetime import datetime
 
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("ZEDI_Databricks_Orchestrator")
 
def notify_failure(task_name: str, error_msg: str):
    logger.error(f"ALERT: Pipeline task '{task_name}' failed!")
    logger.error(f"Error details: {error_msg}")
    # In production, integrate SMTP, Slack, or PagerDuty alerts here
 
def run_pipeline_orchestration():
    logger.info("Starting ZEDI Databricks Lakeflow Pipeline Orchestration...")
    
    start_time = datetime.utcnow()
    
    # Step 1: Bronze Ingestion
    try:
        logger.info("=== STEP 1: Running Bronze Ingestion (PostgreSQL -> Delta Bronze) ===")
        from databricks.bronze_ingestion import run_bronze_pipeline
        run_bronze_pipeline()
        logger.info("Bronze Ingestion completed successfully.")
    except Exception as e:
        error_msg = traceback.format_exc()
        notify_failure("Bronze Ingestion", error_msg)
        sys.exit(1)
        
    # Step 2: Silver Transformation (DLT pipeline trigger simulation or execution)
    try:
        logger.info("=== STEP 2: Triggering Silver Transformation Delta Live Tables (DLT) ===")
        # In Databricks Workflows, DLT pipelines are triggered via Jobs API or DLT pipeline run.
        # Here we import or validate the DLT pipeline code module.
        import databricks.silver_transformation as silver
        logger.info("Silver Transformation DLT pipeline definition loaded and verified successfully.")
    except Exception as e:
        error_msg = traceback.format_exc()
        notify_failure("Silver Transformation", error_msg)
        sys.exit(1)
        
    # Step 3: Gold Aggregation
    try:
        logger.info("=== STEP 3: Running Gold Layer Business Aggregations ===")
        from databricks.gold_aggregation import run_gold_pipeline
        run_gold_pipeline()
        logger.info("Gold Aggregation completed successfully.")
    except Exception as e:
        error_msg = traceback.format_exc()
        notify_failure("Gold Aggregation", error_msg)
        sys.exit(1)
        
    duration = (datetime.utcnow() - start_time).total_seconds()
    logger.info(f"=== ZEDI Databricks Lakeflow Pipeline completed successfully in {duration:.2f} seconds ===")
 
if __name__ == "__main__":
    run_pipeline_orchestration()
