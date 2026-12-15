   - Produces analytics-ready reporting datasets for downstream BI tools.
 
4. **Orchestration (`databricks/orchestration_workflow.py`)**:
   - Orchestrates sequential execution of Bronze → Silver → Gold with failure handling and monitoring routines.
 
---
 
## Prerequisites & Secrets Setup in Databricks
 
1. **Databricks Workspace** (Unity Catalog enabled or Hive Metastore).
2. **PostgreSQL Connectivity**: Ensure your Databricks cluster/warehouse has network access to your PostgreSQL database.
3. **Secrets Management**: Configure Databricks Secrets for PostgreSQL credentials:
   ```bash
   databricks secrets create-scope --scope zedi-secret-scope
   databricks secrets put --scope zedi-secret-scope --key postgres-host --string-value "<your-postgres-host>"
   databricks secrets put --scope zedi-secret-scope --key postgres-port --string-value "5432"
   databricks secrets put --scope zedi-secret-scope --key postgres-db --string-value "<your-db>"
   databricks secrets put --scope zedi-secret-scope --key postgres-user --string-value "<your-user>"
   databricks secrets put --scope zedi-secret-scope --key postgres-password --string-value "<your-password>"
   ```
 
---
 
## Step-by-Step Deployment Guide in Databricks
 
### Step 1: Upload Files to Databricks Workspace (Repos or DBFS)
1. Clone or upload the repository into a Databricks Repo in your workspace.
2. Ensure the following path structure is maintained:
   - `databricks/config/databricks_pipeline_config.yaml`
   - `databricks/bronze_ingestion.py`
   - `databricks/silver_transformation.py`
   - `databricks/gold_aggregation.py`
   - `databricks/orchestration_workflow.py`
 
### Step 2: Configure Environment Variables in Cluster
In your Databricks Spark cluster configuration (Advanced Options → Spark Env Variables), set:
```env
POSTGRES_HOST=<your-postgres-host>
POSTGRES_PORT=5432
POSTGRES_DB=<your-database>
POSTGRES_USER=<your-user>
POSTGRES_PASSWORD=<your-password>
```
 
### Step 3: Run Bronze Ingestion Pipeline
Create a Databricks Notebook or Job task pointing to `databricks/bronze_ingestion.py` and execute it to extract tables from PostgreSQL into Delta Bronze tables.
 
### Step 4: Create and Run Delta Live Tables (DLT) Pipeline for Silver Layer
1. In Databricks UI, navigate to **Delta Live Tables** and click **Create Pipeline**.
2. **Pipeline Name**: `ZEDI-Silver-Transformation-Pipeline`
3. **Notebook / Source Path**: Select `databricks/silver_transformation.py`.
4. **Target Schema**: `silver` (with catalog e.g. `hive_metastore`).
5. **Pipeline Mode**: Continuous or Triggered.
6. Click **Start** to run validation, quarantine, and transformation into Silver Delta tables.
 
### Step 5: Run Gold Aggregation Pipeline
Create a Databricks Notebook or Job task pointing to `databricks/gold_aggregation.py` to calculate business aggregates and populate Gold Delta tables (`gold_daily_transaction_summary`, `gold_account_performance`).
 
### Step 6: Orchestration via Databricks Workflows
1. Navigate to **Workflows** → **Create Job** (`ZEDI_End_to_End_Pipeline`).
2. Add tasks:
   - **Task 1 (Bronze)**: Python script task pointing to `databricks/bronze_ingestion.py`.
   - **Task 2 (Silver)**: DLT pipeline task pointing to `ZEDI-Silver-Transformation-Pipeline` (depends on Task 1).
   - **Task 3 (Gold)**: Python script task pointing to `databricks/gold_aggregation.py` (depends on Task 2).
3. Configure email/webhook notifications on failure.
4. Click **Run Now** to test the complete end-to-end Databricks Lakeflow pipeline.
