# Databricks notebook source
# MAGIC %md
# MAGIC # nb_03 Installed base
# MAGIC
# MAGIC **Question:** deals we have already won keep ramping up. How much margin will they bring in the next months?
# MAGIC
# MAGIC **Method, in four steps**
# MAGIC 1. Every won deal starts producing margin in a start month. After that it earns `expected margin x ramp curve` (nb_01).
# MAGIC 2. Add up the deals of each company: this is the company's *modelled* margin.
# MAGIC 3. The model is never exactly right for a company, so we check it against the last 3 months of real margin and scale it
# MAGIC    (a calibration factor, never below 0.5 or above 2).
# MAGIC 4. Forecast = real margin in the cutoff month + the modelled *increase* since then x calibration.
# MAGIC    Starting from the real number keeps the forecast continuous with history.
# MAGIC
# MAGIC **Reads:** `stg_financials__company_month`, `int_opportunity_sequenced`, `ramp_curve`, `dim_company`  |  **Writes:** `forecast_layer_installed_base`

# COMMAND ----------

# Parameters: the same first cell in all five notebooks.
import json
import numpy as np
import pandas as pd

dbutils.widgets.text("cutoff_date", "auto")          # "auto" = last day of the latest month with reported margin
dbutils.widgets.text("horizon_months", "26")         # how many months to forecast
dbutils.widgets.text("window_start", "auto")         # "current execution" window: first day
dbutils.widgets.text("window_end", "auto")           # "current execution" window: last day
dbutils.widgets.text("scenario_id", "base")
dbutils.widgets.text("run_id", "manual")
dbutils.widgets.text("lever_win_rate", "1.0")        # 1.10 = win 10% more often
dbutils.widgets.text("lever_deal_value", "1.0")      # 1.10 = deals 10% bigger
dbutils.widgets.text("lever_creation_rate", "1.0")   # 1.10 = 10% more new opportunities
dbutils.widgets.text("lever_upsell_rate", "1.0")     # 1.10 = 10% more opportunities on existing customers
dbutils.widgets.text("retention_monthly", "1.0")     # 1.0 = no churn (there is none in this data)

STAGING = "workspace.adyen_finance_staging"
MARTS = "workspace.adyen_finance_marts"

scenario_id = dbutils.widgets.get("scenario_id")
run_id = dbutils.widgets.get("run_id")
horizon = int(dbutils.widgets.get("horizon_months"))
retention = float(dbutils.widgets.get("retention_monthly"))

cutoff_text = dbutils.widgets.get("cutoff_date")
if cutoff_text == "auto":
    cutoff_text = str(spark.sql(f"select last_day(max(report_month)) from {STAGING}.stg_financials__company_month").first()[0])
cutoff = pd.Timestamp(cutoff_text)                                   # last day of the cutoff month
cutoff_month = cutoff.to_period("M").to_timestamp()                  # first day of the cutoff month

print("run", run_id, "| scenario", scenario_id, "| cutoff", cutoff.date(), "| horizon", horizon, "months | retention", retention)

# COMMAND ----------

def save(pdf, table):
    """Write a result table. Only this run's rows are replaced, so other runs stay in the table."""
    pdf = pdf.copy()
    pdf.insert(0, "scenario_id", scenario_id)
    pdf.insert(0, "run_id", run_id)
    pdf["cutoff_date"] = cutoff.date()
    for col in pdf.columns:
        if pdf[col].dtype.kind == "M":
            pdf[col] = pdf[col].dt.date
        elif pdf[col].dtype.kind == "i":                        # whole numbers are always written as 64-bit, like the table
            pdf[col] = pdf[col].astype("int64")
    full_name = f"{MARTS}.{table}"
    writer = spark.createDataFrame(pdf).write.mode("overwrite")
    if spark.catalog.tableExists(full_name):
        writer = writer.option("replaceWhere", f"run_id = '{run_id}' AND scenario_id = '{scenario_id}'")
    writer.saveAsTable(full_name)

# COMMAND ----------

# Step 1. Read the data known at the cutoff.
fin = spark.sql(f"select company, report_month, cast(gross_margin as double) as gm from {STAGING}.stg_financials__company_month").toPandas()
fin["report_month"] = pd.to_datetime(fin["report_month"])
fin = fin[fin["report_month"] <= cutoff]

deals = spark.sql(f"select company, deal_rank, offering, cast(expected_gm_1y as double) as expected, closed_date from {STAGING}.int_opportunity_sequenced").toPandas()
deals["closed_date"] = pd.to_datetime(deals["closed_date"])
deals = deals[deals["closed_date"] <= cutoff]

ramp = spark.sql(f"select offering, months_live, ratio from {MARTS}.ramp_curve where run_id = '{run_id}' and scenario_id = '{scenario_id}'").toPandas()
dim_company = spark.sql(f"select company, offering, vertical, region_key, team_key from {MARTS}.dim_company").toPandas()

# COMMAND ----------

# Step 2. When does each deal start producing margin?
first_margin = fin.groupby("company")["report_month"].min()                         # first month with real margin
deals["start_month"] = deals["closed_date"].dt.to_period("M").dt.to_timestamp()     # an upsell starts in the month it closes
is_first_deal = deals["deal_rank"] == 1
deals.loc[is_first_deal, "start_month"] = deals.loc[is_first_deal, "company"].map(first_margin)   # a first deal starts when margin appears
deals["start_month"] = deals["start_month"].fillna(cutoff_month + pd.DateOffset(months=1))         # no margin yet: starts next month

# Deals with no known offering use the pooled ("All") ramp curve.
deals["ramp_key"] = deals["offering"].where(deals["offering"].isin(["Enterprise", "Platforms"]), "All")
ramp_by_offering = {name: curve.set_index("months_live")["ratio"] for name, curve in ramp.groupby("offering")}

# COMMAND ----------

# Step 3. Modelled margin per company and month: expected margin x ramp, summed over the company's live deals.
# The three months up to the cutoff are included, they are needed for the calibration.
month_list = pd.date_range(cutoff_month - pd.DateOffset(months=2), periods=3 + horizon, freq="MS")
pieces = []
for month in month_list:
    live = deals[deals["start_month"] <= month]                                     # deals that have started by this month
    months_live = (month.year - live["start_month"].dt.year) * 12 + month.month - live["start_month"].dt.month + 1
    months_live = months_live.clip(upper=60)                                        # the ramp curve has 60 months
    ratio = [ramp_by_offering[key][m] for key, m in zip(live["ramp_key"], months_live)]
    pieces.append(pd.DataFrame({"company": live["company"].values, "month": month, "gm_model": live["expected"].values * np.array(ratio)}))
model = pd.concat(pieces).pivot_table(index="company", columns="month", values="gm_model", aggfunc="sum", fill_value=0)
model = model.reindex(columns=month_list, fill_value=0)

# COMMAND ----------

# Step 4. Calibration: real margin over the last 3 months divided by modelled margin over the same months.
actual = fin.pivot_table(index="company", columns="report_month", values="gm", aggfunc="sum")
actual = actual.reindex(index=model.index)
last3 = list(month_list[:3])                                                        # the 3 months up to and including the cutoff month
actual_now = actual.reindex(columns=[cutoff_month]).iloc[:, 0].fillna(0)
actual_last3 = actual.reindex(columns=last3).sum(axis=1)
model_last3 = model[last3].sum(axis=1)
calibration = (actual_last3 / model_last3).replace([np.inf, -np.inf], np.nan).fillna(1.0).clip(0.5, 2.0)
print("calibration factor: 10th / median / 90th percentile =", calibration.quantile([0.1, 0.5, 0.9]).round(3).tolist())

# COMMAND ----------

# Step 5. Forecast: real margin at the cutoff + modelled increase x calibration, reduced by retention for each month ahead.
pieces = []
for k in range(1, horizon + 1):
    month = cutoff_month + pd.DateOffset(months=k)
    gm = (actual_now + (model[month] - model[cutoff_month]) * calibration) * retention ** k
    pieces.append(pd.DataFrame({"company": gm.index, "month": month, "gm": gm.values}))
forecast = pd.concat(pieces).merge(dim_company, on="company", how="left")
forecast = forecast[["company", "offering", "vertical", "region_key", "team_key", "month", "gm"]]

# COMMAND ----------

# Step 6. Save and check.
save(forecast, "forecast_layer_installed_base")

monthly = forecast.groupby("month")["gm"].sum()
fit = float(model[cutoff_month].sum() / actual_now.sum())
step_up = float(monthly.iloc[0] / actual_now.sum())
unmodelled = float(fin[(fin["report_month"] == cutoff_month) & (~fin["company"].isin(model.index))]["gm"].sum() / actual_now.sum())
by_year = forecast.groupby(forecast["month"].dt.year)["gm"].sum() / 1e6
print("model / actual in the cutoff month:", round(fit, 3), "| first forecast month / actual:", round(step_up, 3))
print("forecast by year (EUR m):", by_year.round(1).to_dict())

assert 0.9 <= fit <= 1.1, "the model should explain the cutoff month within 10%"
assert 0.95 <= step_up <= 1.08, "the first forecast month should be close to the last real month"
assert monthly.iloc[-1] > monthly.iloc[0], "installed base keeps ramping, so margin should grow"
assert unmodelled < 0.01, "companies with margin but no won deal at the cutoff should be a rounding error"

summary = {
    "companies": int(len(model)),
    "actual_gm_cutoff_month_m": round(float(actual_now.sum()) / 1e6, 2),
    "model_over_actual": round(fit, 3),
    "first_forecast_month_over_actual": round(step_up, 3),
    "unmodelled_share_of_actual": round(unmodelled, 4),
    "forecast_by_year_m": {str(k): round(float(v), 1) for k, v in by_year.items()},
}
print(summary)
dbutils.notebook.exit(json.dumps(summary))
