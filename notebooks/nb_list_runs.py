# Databricks notebook source
# MAGIC %md
# MAGIC # list_runs: which forecast runs does the monthly job start?
# MAGIC
# MAGIC Glue between the scenario table and the monthly job. It
# MAGIC 1. stops with an error if the daily refresh has not run in the last 48 hours (we do not forecast on stale data),
# MAGIC 2. reads the scenarios from the seed `adyen_finance_staging.scenarios`,
# MAGIC 3. adds the two backtests (cutoffs October 2024 and October 2025, same settings as the base scenario),
# MAGIC 4. hands the list to the job, which then starts one `fca_scenario_run` for each entry.

# COMMAND ----------

import json
import pandas as pd

# Step 1. Is the data fresh? The raw tables are rebuilt by the daily refresh.
hours_old = spark.sql("select timestampdiff(HOUR, max(_ingested_at), current_timestamp()) from workspace.adyen_finance_raw.pipeline").first()[0]
print("raw data was refreshed", hours_old, "hours ago")
assert hours_old <= 48, "the daily refresh has not run in the last 48 hours, stopping"

# COMMAND ----------

# Step 2. One run per scenario in the seed. Job parameters are text, so everything becomes text.
scenarios = spark.table("workspace.adyen_finance_staging.scenarios").toPandas()
runs = []
for row in scenarios.itertuples():
    runs.append({
        "scenario_id": row.scenario_id,
        "cutoff_date": "auto",
        "window_start": str(row.window_start),
        "window_end": str(row.window_end),
        "lever_win_rate": str(row.lever_win_rate),
        "lever_deal_value": str(row.lever_deal_value),
        "lever_creation_rate": str(row.lever_creation_rate),
        "lever_upsell_rate": str(row.lever_upsell_rate),
        "retention_monthly": str(row.retention_monthly),
    })

# Step 3. Two backtests: the base scenario as it would have been run at an earlier cutoff.
for scenario_id, cutoff in [("backtest_2024_10", "2024-10-31"), ("backtest_2025_10", "2025-10-31")]:
    runs.append({"scenario_id": scenario_id, "cutoff_date": cutoff, "window_start": "auto", "window_end": "auto",
                 "lever_win_rate": "1.0", "lever_deal_value": "1.0", "lever_creation_rate": "1.0",
                 "lever_upsell_rate": "1.0", "retention_monthly": "1.0"})

# COMMAND ----------

# Step 4. Hand the list to the job.
print(pd.DataFrame(runs)[["scenario_id", "cutoff_date", "window_start", "window_end", "lever_win_rate"]].to_string(index=False))
dbutils.jobs.taskValues.set(key="runs", value=runs)
dbutils.notebook.exit(json.dumps({"runs": len(runs)}))
