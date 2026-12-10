# Databricks notebook source
# MAGIC %md
# MAGIC # nb_00 Load the raw files
# MAGIC
# MAGIC First task of the daily refresh. Copies the two CSV files in the landing volume into the raw tables, exactly as they are
# MAGIC (every column text, headers unchanged). To refresh the whole solution with new data, upload new `financials.csv` and
# MAGIC `pipeline.csv` to the volume `workspace.adyen_finance_raw.landing`; the next daily run picks them up.
# MAGIC
# MAGIC The two statements are the same as in `sql/01_bronze_load.sql`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.adyen_finance_raw.financials
# MAGIC TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')
# MAGIC AS
# MAGIC SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
# MAGIC FROM read_files('/Volumes/workspace/adyen_finance_raw/landing/financials.csv', format => 'csv', header => true, inferSchema => false)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.adyen_finance_raw.pipeline
# MAGIC TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')
# MAGIC AS
# MAGIC SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
# MAGIC FROM read_files('/Volumes/workspace/adyen_finance_raw/landing/pipeline.csv', format => 'csv', header => true, inferSchema => false)

# COMMAND ----------

# Check that both tables have rows.
for table in ["financials", "pipeline"]:
    rows = spark.table(f"workspace.adyen_finance_raw.{table}").count()
    assert rows > 0, f"{table} is empty"
    print(table, rows, "rows")
