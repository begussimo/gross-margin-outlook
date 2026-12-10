# Databricks notebook source
# MAGIC %md
# MAGIC # nb_05 Assemble the forecast and check it against history
# MAGIC
# MAGIC 1. **Assemble.** Stack the three layers (installed base, open pipeline, future pipeline) into `fct_forecast_gm_monthly`.
# MAGIC    Volume is not forecast on its own: it is margin divided by the take rate of the last 12 months.
# MAGIC 2. **Benchmark.** A deliberately simple "continue the trend" forecast of total margin, so the structural model has something to beat.
# MAGIC 3. **Backtest.** When the cutoff is in the past (for example October 2025), compare the forecast with what really happened, in total
# MAGIC    and per layer. This is the evidence that the method works.
# MAGIC 4. **Parameters.** One row per run saying exactly what was assumed, so every number can be traced.
# MAGIC
# MAGIC **Reads:** the three layer tables, `stg_financials__company_month`, `int_deal_gm_allocation`, `stg_pipeline__opportunity`
# MAGIC  |  **Writes:** `fct_forecast_gm_monthly`, `fct_backtest`, `fct_scenario_parameters`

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

cutoff_text = dbutils.widgets.get("cutoff_date")
if cutoff_text == "auto":
    cutoff_text = str(spark.sql(f"select last_day(max(report_month)) from {STAGING}.stg_financials__company_month").first()[0])
cutoff = pd.Timestamp(cutoff_text)                                   # last day of the cutoff month
cutoff_month = cutoff.to_period("M").to_timestamp()                  # first day of the cutoff month

window_start = dbutils.widgets.get("window_start")
window_end = dbutils.widgets.get("window_end")
window_start = cutoff_month - pd.DateOffset(months=11) if window_start == "auto" else pd.Timestamp(window_start)
window_end = cutoff if window_end == "auto" else pd.Timestamp(window_end)

print("run", run_id, "| scenario", scenario_id, "| cutoff", cutoff.date(), "| horizon", horizon, "months")

# COMMAND ----------

def save(pdf, table, sid=None):
    """Write a result table. Only the rows of this run and scenario are replaced, so other runs stay in the table."""
    sid = sid or scenario_id
    pdf = pdf.copy()
    pdf.insert(0, "scenario_id", sid)
    pdf.insert(0, "run_id", run_id)
    pdf["cutoff_date"] = cutoff.date()
    for col in pdf.columns:
        if pdf[col].dtype.kind == "M" and col != "created_at":   # dates are written as dates; created_at keeps its time
            pdf[col] = pdf[col].dt.date
        elif pdf[col].dtype.kind == "i":                        # whole numbers are always written as 64-bit, like the table
            pdf[col] = pdf[col].astype("int64")
    full_name = f"{MARTS}.{table}"
    writer = spark.createDataFrame(pdf).write.mode("overwrite")
    if spark.catalog.tableExists(full_name):
        writer = writer.option("replaceWhere", f"run_id = '{run_id}' AND scenario_id = '{sid}'")
    writer.saveAsTable(full_name)

# COMMAND ----------

# Step 1. Read the three layers of this run and add them up per group and month.
mine = f"where run_id = '{run_id}' and scenario_id = '{scenario_id}'"       # only the rows of this run and scenario
keys = ["region_key", "team_key", "offering", "vertical", "month"]
installed = spark.sql(f"select * from {MARTS}.forecast_layer_installed_base {mine}").toPandas()
installed = installed.groupby(keys)["gm"].sum().reset_index().assign(layer="installed_base")
open_pipeline = spark.sql(f"select * from {MARTS}.forecast_layer_open_pipeline {mine}").toPandas()
open_pipeline = open_pipeline.groupby(keys)["gm"].sum().reset_index().assign(layer="open_pipeline")
future_pipeline = spark.sql(f"select * from {MARTS}.forecast_layer_future_pipeline {mine}").toPandas()
future_pipeline = future_pipeline.groupby(keys)["gm"].sum().reset_index().assign(layer="future_pipeline")
forecast = pd.concat([installed, open_pipeline, future_pipeline], ignore_index=True)
forecast["month"] = pd.to_datetime(forecast["month"])

# COMMAND ----------

# Step 2. Volume = margin / take rate, where the take rate is margin / volume over the last 12 months before the cutoff.
fin = spark.sql(f"select report_month, cast(gross_margin as double) as gm, cast(volume as double) as vol from {STAGING}.stg_financials__company_month").toPandas()
fin["report_month"] = pd.to_datetime(fin["report_month"])
known = fin[fin["report_month"] <= cutoff]
last12 = known[known["report_month"] > cutoff_month - pd.DateOffset(months=12)]
take_rate = last12["gm"].sum() / last12["vol"].sum()

forecast = forecast.rename(columns={"gm": "gross_margin"})
forecast["volume"] = forecast["gross_margin"] / take_rate
print("take rate:", round(take_rate, 5))

# COMMAND ----------

# Step 3. Benchmark: continue the growth of the last 12 months, but let the growth rate fade by 2% every month.
benchmark_rows = []
last_year = known.groupby("report_month")["gm"].sum().sort_index().tail(12)
growth = np.polyfit(np.arange(len(last_year)), np.log(last_year.values), 1)[0]      # average monthly growth, in logs
level = last_year.iloc[-1]
for k in range(1, horizon + 1):
    growth = growth * 0.98
    level = level * np.exp(growth)
    benchmark_rows.append({"layer": "total", "region_key": "Global", "team_key": "Global", "offering": "All", "vertical": "All",
                           "month": cutoff_month + pd.DateOffset(months=k), "gross_margin": level, "volume": level / take_rate})
benchmark = pd.DataFrame(benchmark_rows)
benchmark_id = "ts_benchmark_" + scenario_id
run_benchmark = scenario_id == "base" or scenario_id.startswith("backtest")        # the levers do not change it, so one per cutoff is enough

# COMMAND ----------

# Step 4. Backtest: only when the cutoff is in the past, so that real months exist to compare with.
data_end = fin["report_month"].max()
backtest = pd.DataFrame()
if cutoff_month < data_end:
    # What really happened after the cutoff, per layer. A deal belongs to the layer it was in at the cutoff.
    alloc = spark.sql(f"""
        select a.report_month, cast(a.allocated_gm as double) as gm, o.created_date, o.closed_date
        from {STAGING}.int_deal_gm_allocation a
        join {STAGING}.stg_pipeline__opportunity o using (opportunity_id)
    """).toPandas()
    alloc["report_month"] = pd.to_datetime(alloc["report_month"])
    alloc["created_date"] = pd.to_datetime(alloc["created_date"])
    alloc["closed_date"] = pd.to_datetime(alloc["closed_date"])
    alloc = alloc[alloc["report_month"] > cutoff]
    alloc["layer"] = np.where(alloc["closed_date"] <= cutoff, "installed_base",
                              np.where(alloc["created_date"] <= cutoff, "open_pipeline", "future_pipeline"))
    actual_layer = alloc.groupby(["layer", "report_month"])["gm"].sum().reset_index()
    actual_total = fin[fin["report_month"] > cutoff].groupby("report_month")["gm"].sum().reset_index().assign(layer="total")
    actual = pd.concat([actual_layer, actual_total]).rename(columns={"report_month": "month", "gm": "actual_gm"})

    def compare(forecast_rows, layer_names):
        """Forecast per layer and month next to the actual margin, for months that have actuals."""
        by_layer = forecast_rows.groupby(["layer", "month"])["gross_margin"].sum().reset_index()
        total = forecast_rows.groupby("month")["gross_margin"].sum().reset_index().assign(layer="total")
        by_layer = by_layer[by_layer["layer"] != "total"]            # the benchmark is already a total: do not count it twice
        both = pd.concat([by_layer, total]).rename(columns={"gross_margin": "forecast_gm"})
        both = both[both["layer"].isin(layer_names) & (both["month"] <= data_end)]
        both = both.merge(actual, on=["layer", "month"], how="left")
        both["actual_gm"] = both["actual_gm"].fillna(0)
        both["months_ahead"] = (both["month"].dt.year - cutoff_month.year) * 12 + both["month"].dt.month - cutoff_month.month
        both["pct_error"] = np.where(both["actual_gm"] > 0, (both["forecast_gm"] - both["actual_gm"]) / both["actual_gm"], np.nan)
        return both

    backtest = compare(forecast, ["installed_base", "open_pipeline", "future_pipeline", "total"])
    benchmark_backtest = compare(benchmark, ["total"])

    first_year = backtest[(backtest["layer"] == "total") & (backtest["months_ahead"] <= 12)]
    mape_12 = float(first_year["pct_error"].abs().mean())
    bias_12 = float(first_year["pct_error"].mean())
    bench_12 = benchmark_backtest[benchmark_backtest["months_ahead"] <= 12]
    mape_12_benchmark = float(bench_12["pct_error"].abs().mean())
    print(f"backtest, total margin, first {len(first_year)} months: error {mape_12:.1%} (average miss), bias {bias_12:+.1%} | trend benchmark error {mape_12_benchmark:.1%}")
    for layer, rows in backtest.groupby("layer"):
        rows = rows[rows["months_ahead"] <= 12]
        print(f"  {layer:15s} average miss {rows['pct_error'].abs().mean():.1%} | actual margin in those months EUR {rows['actual_gm'].sum() / 1e6:,.1f}m")
else:
    mape_12, bias_12, mape_12_benchmark = np.nan, np.nan, np.nan
    print("cutoff is the last month of data: nothing to compare with, no backtest")

# COMMAND ----------

# Step 5. Save everything.
save(forecast, "fct_forecast_gm_monthly")
if run_benchmark:
    save(benchmark, "fct_forecast_gm_monthly", sid=benchmark_id)
if len(backtest) > 0:
    save(backtest, "fct_backtest")
    if run_benchmark:
        save(benchmark_backtest, "fct_backtest", sid=benchmark_id)

parameters = pd.DataFrame([{
    "horizon_months": horizon,
    "window_start": window_start,
    "window_end": window_end,
    "lever_win_rate": float(dbutils.widgets.get("lever_win_rate")),
    "lever_deal_value": float(dbutils.widgets.get("lever_deal_value")),
    "lever_creation_rate": float(dbutils.widgets.get("lever_creation_rate")),
    "lever_upsell_rate": float(dbutils.widgets.get("lever_upsell_rate")),
    "retention_monthly": float(dbutils.widgets.get("retention_monthly")),
    "take_rate": float(take_rate),
    "backtest_error_12m_total": mape_12,
    "backtest_error_12m_benchmark": mape_12_benchmark,
    "created_at": pd.Timestamp.now(),
}])
save(parameters, "fct_scenario_parameters")

# COMMAND ----------

# Step 6. Check and report.
by_layer_year = forecast.groupby([forecast["month"].dt.year, "layer"])["gross_margin"].sum().unstack() / 1e6
total_by_year = by_layer_year.sum(axis=1)
first_month_total = forecast[forecast["month"] == cutoff_month + pd.DateOffset(months=1)]["gross_margin"].sum()
actual_cutoff_month = known[known["report_month"] == cutoff_month]["gm"].sum()
print(by_layer_year.round(1))

assert set(forecast["layer"]) == {"installed_base", "open_pipeline", "future_pipeline"}, "all three layers must be present"
assert forecast["month"].nunique() == horizon, "one block of rows per horizon month"
assert (forecast["gross_margin"] >= 0).all(), "no negative margin"
assert 0.95 <= first_month_total / actual_cutoff_month <= 1.10, "the first forecast month should be close to the last real month"

summary = {
    "scenario": scenario_id,
    "cutoff": str(cutoff.date()),
    "forecast_by_year_m": {str(k): round(float(v), 1) for k, v in total_by_year.items()},
    "share_not_yet_won": {str(k): round(float(1 - v["installed_base"] / v.sum()), 3) for k, v in by_layer_year.iterrows()},
    "first_month_over_last_actual": round(float(first_month_total / actual_cutoff_month), 3),
    "backtest_error_12m_total": None if np.isnan(mape_12) else round(mape_12, 4),
    "backtest_bias_12m_total": None if np.isnan(bias_12) else round(bias_12, 4),
    "backtest_error_12m_benchmark": None if np.isnan(mape_12_benchmark) else round(mape_12_benchmark, 4),
}
print(json.dumps(summary, indent=1))
dbutils.notebook.exit(json.dumps(summary))
