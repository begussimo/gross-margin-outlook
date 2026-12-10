-- Bronze load: raw copies of the two case files, every column kept as STRING, headers kept exactly as in the CSV.
-- Column mapping lets Delta keep spaces and the euro sign in column names.
-- Run in the Databricks SQL editor or through the SQL Statements API on the Serverless Starter Warehouse.

CREATE OR REPLACE TABLE workspace.adyen_finance_raw.financials
TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name',
  'delta.minReaderVersion' = '2',
  'delta.minWriterVersion' = '5'
)
AS
SELECT
  *,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/workspace/adyen_finance_raw/landing/financials.csv',
  format => 'csv',
  header => true,
  inferSchema => false
);

CREATE OR REPLACE TABLE workspace.adyen_finance_raw.pipeline
TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name',
  'delta.minReaderVersion' = '2',
  'delta.minWriterVersion' = '5'
)
AS
SELECT
  *,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/workspace/adyen_finance_raw/landing/pipeline.csv',
  format => 'csv',
  header => true,
  inferSchema => false
);
