# Databricks notebook source
# MAGIC %md
# MAGIC # nb_01 Ramp curve
# MAGIC
# MAGIC **Question:** a won deal comes with an "expected monthly gross margin once it is 12 months on the platform".
# MAGIC How much of that do we actually earn in month 1, 2, 3 ... 60?
# MAGIC
# MAGIC **Method:** take companies with exactly one won deal (so no upsell muddies the picture), divide their real monthly margin
# MAGIC by the deal's expected margin, and take the median for each month since go-live, per offering.
# MAGIC
# MAGIC **Reads:** `stg_financials__company_month`, `int_opportunity_sequenced`  |  **Writes:** `ramp_curve`
# MAGIC
# MAGIC Only data known at the cutoff date is used, so the same notebook also runs for backtests.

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

print("run", run_id, "| scenario", scenario_id, "| cutoff", cutoff.date())

# COMMAND ----------

def save(pdf, table):
    """Write a result table. Only this run's rows are replaced, so other runs stay in the table."""
    pdf = pdf.copy()
    pdf.insert(0, "scenario_id", scenario_id)
    pdf.insert(0, "run_id", run_id)
    pdf["cutoff_date"] = cutoff.date()
    for col in pdf.columns:
        if pdf[col].dtype.kind == "i":                          # whole numbers are always written as 64-bit, like the table
            pdf[col] = pdf[col].astype("int64")
    full_name = f"{MARTS}.{table}"
    writer = spark.createDataFrame(pdf).write.mode("overwrite")
    if spark.catalog.tableExists(full_name):
        writer = writer.option("replaceWhere", f"run_id = '{run_id}' AND scenario_id = '{scenario_id}'")
    writer.saveAsTable(full_name)

# COMMAND ----------

# Step 1. Read the data and keep only what was known at the cutoff.
fin = spark.sql(f"select company, report_month, cast(gross_margin as double) as gm from {STAGING}.stg_financials__company_month").toPandas()
fin["report_month"] = pd.to_datetime(fin["report_month"])
fin = fin[fin["report_month"] <= cutoff]

deals = spark.sql(f"select company, offering, cast(expected_gm_1y as double) as expected, closed_date from {STAGING}.int_opportunity_sequenced").toPandas()
deals["closed_date"] = pd.to_datetime(deals["closed_date"])
deals = deals[deals["closed_date"] <= cutoff]

# COMMAND ----------

# Step 2. Keep companies with exactly one won deal and an expected margin of at least 20,000.
deals_per_company = deals.groupby("company").size()
single = deals[deals["company"].map(deals_per_company) == 1]
single = single[single["expected"] >= 20000]
print("single-deal companies used:", len(single))

# COMMAND ----------

# Step 3. For every margin row, count the months since the company's first margin month (month 1 = first month).
first_month = fin.groupby("company")["report_month"].transform("min")
fin["months_live"] = (fin["report_month"].dt.year - first_month.dt.year) * 12 + fin["report_month"].dt.month - first_month.dt.month + 1

# Step 4. Real margin divided by expected margin.
rows = fin.merge(single[["company", "offering", "expected"]], on="company")
rows["ratio"] = rows["gm"] / rows["expected"]

# COMMAND ----------

# Step 5. Median ratio per offering and month. "All" pools every offering, it is also used for deals with no known offering.
pooled = rows.assign(offering="All")
curve = pd.concat([rows, pooled]).groupby(["offering", "months_live"])["ratio"].agg(median="median", companies="count").reset_index()

# Step 6. Build months 1 to 60 for each curve.
#   - a month with fewer than 10 companies is not trusted: it is replaced by the last trusted month (flat tail)
#   - after month 12 the line is smoothed with a 3-month moving average
result = []
for offering in ["Enterprise", "Platforms", "All"]:
    c = curve[(curve["offering"] == offering) & (curve["companies"] >= 10)].set_index("months_live")["median"]
    c = c.reindex(range(1, 61)).ffill()
    smooth = c.rolling(3, center=True, min_periods=1).mean()
    c = c.where(c.index <= 12, smooth)
    result.append(pd.DataFrame({"offering": offering, "months_live": c.index, "ratio": c.values}))
ramp = pd.concat(result, ignore_index=True)

# COMMAND ----------

# Step 7. Save and check.
save(ramp, "ramp_curve")

view = ramp[ramp["months_live"].isin([1, 3, 6, 12, 18, 24, 36, 48, 60])].pivot(index="offering", columns="months_live", values="ratio").round(2)
print(view)

at12 = ramp[ramp["months_live"] == 12].set_index("offering")["ratio"]
first12 = ramp[(ramp["offering"] == "All") & (ramp["months_live"] <= 12)]["ratio"]
assert 0.68 <= at12["All"] <= 0.78, "month-12 ratio should be about 0.73"
assert at12["Enterprise"] > at12["Platforms"], "Enterprise ramps faster than Platforms"
assert (first12.diff().dropna() > 0).all(), "the curve must rise every month for the first 12 months"

summary = {
    "single_deal_companies": int(len(single)),
    "ratio_month_12": {k: round(float(v), 3) for k, v in at12.items()},
    "ratio_month_36_all": round(float(ramp[(ramp["offering"] == "All") & (ramp["months_live"] == 36)]["ratio"].iloc[0]), 3),
}
print(summary)
dbutils.notebook.exit(json.dumps(summary))
