# Databricks notebook source
# MAGIC %md
# MAGIC # nb_02 Win and loss rates, deal values, new opportunities
# MAGIC
# MAGIC Measures "current execution" over the window (default: the last 12 months before the cutoff).
# MAGIC
# MAGIC 1. **Hazards.** For every month in the window we look at each opportunity that was still open and ask: was it won, lost, or
# MAGIC    still open at the end of the month? Grouped by how old the opportunity was, that gives the monthly chance of a win and of a loss.
# MAGIC 2. **Deal values.** The expected margin of deals won in the window, grouped by how long the deal took to close.
# MAGIC    (The expected margin written on open opportunities is a placeholder, so we never use it.)
# MAGIC 3. **New opportunities.** How many opportunities were created per month, split by offering and vertical and by whether the
# MAGIC    company was already a customer (an upsell opportunity) or not (a new logo).
# MAGIC
# MAGIC **Reads:** `stg_pipeline__opportunity`, `int_offering_backfill`, `dim_company`  |  **Writes:** `hazard_rates`, `deal_value_distribution`, `creation_rate`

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

print("run", run_id, "| scenario", scenario_id, "| cutoff", cutoff.date(), "| window", window_start.date(), "to", window_end.date())

# COMMAND ----------

def age_bucket(age):
    """Group the age of an opportunity (months since it was created) into buckets. Same buckets as the dbt models."""
    if age < 3:
        return f"{int(age):02d}"
    if age < 6:
        return "03-05"
    if age < 12:
        return "06-11"
    if age < 18:
        return "12-17"
    if age < 24:
        return "18-23"
    if age < 36:
        return "24-35"
    if age < 48:
        return "36-47"
    return "48+"


def cycle_bucket(months):
    """Group the time a deal took from creation to close (in months) into buckets."""
    if months < 3:
        return "0-3"
    if months < 6:
        return "3-6"
    if months < 12:
        return "6-12"
    if months < 18:
        return "12-18"
    if months < 24:
        return "18-24"
    if months < 36:
        return "24-36"
    return "36+"


def save(pdf, table):
    """Write a result table. Only this run's rows are replaced, so other runs stay in the table."""
    pdf = pdf.copy()
    pdf.insert(0, "scenario_id", scenario_id)
    pdf.insert(0, "run_id", run_id)
    pdf["cutoff_date"] = cutoff.date()
    pdf["window_start"] = window_start.date()
    pdf["window_end"] = window_end.date()
    for col in pdf.columns:
        if pdf[col].dtype.kind == "i":                          # whole numbers are always written as 64-bit, like the table
            pdf[col] = pdf[col].astype("int64")
    full_name = f"{MARTS}.{table}"
    writer = spark.createDataFrame(pdf).write.mode("overwrite")
    if spark.catalog.tableExists(full_name):
        writer = writer.option("replaceWhere", f"run_id = '{run_id}' AND scenario_id = '{scenario_id}'")
    writer.saveAsTable(full_name)

# COMMAND ----------

# Step 1. Read the opportunities and look at them as they were on the cutoff date.
opp = spark.sql(f"""
    select o.opportunity_id, o.company, o.stage, o.created_date, o.closed_date,
           cast(o.expected_gm_1y as double) as expected, b.offering, b.vertical
    from {STAGING}.stg_pipeline__opportunity o
    join {STAGING}.int_offering_backfill b using (opportunity_id)
""").toPandas()
opp["created_date"] = pd.to_datetime(opp["created_date"])
opp["closed_date"] = pd.to_datetime(opp["closed_date"])

opp = opp[opp["created_date"] <= cutoff]                                        # not created yet = not there
closed_by_cutoff = opp["closed_date"].notna() & (opp["closed_date"] <= cutoff)  # closed later = still open at the cutoff
opp["stage_asof"] = np.where(closed_by_cutoff, opp["stage"], "Open")
opp["closed_asof"] = opp["closed_date"].where(closed_by_cutoff)

# Months as whole numbers (year * 12 + month) make "how many months between" a simple subtraction.
opp["created_idx"] = opp["created_date"].dt.year * 12 + opp["created_date"].dt.month
opp["closed_idx"] = opp["closed_asof"].dt.year * 12 + opp["closed_asof"].dt.month
print("opportunities known at cutoff:", len(opp), "| open:", int((opp["stage_asof"] == "Open").sum()))

# COMMAND ----------

# Step 2. Hazards. One observation = one opportunity in one month while it was still open.
months = pd.date_range(window_start.to_period("M").to_timestamp(), window_end, freq="MS")
pieces = []
for month in months:
    month_idx = month.year * 12 + month.month
    still_open = (opp["closed_idx"].isna()) | (opp["closed_idx"] >= month_idx)
    at_risk = opp[(opp["created_idx"] <= month_idx) & still_open]
    age = month_idx - at_risk["created_idx"]
    closes_now = at_risk["closed_idx"] == month_idx
    pieces.append(pd.DataFrame({
        "age_bucket": age.apply(age_bucket),
        "won": (closes_now & (at_risk["stage_asof"] == "Won")).astype(int),
        "lost": (closes_now & (at_risk["stage_asof"] == "Lost")).astype(int),
    }))
observations = pd.concat(pieces)

hazard = observations.groupby("age_bucket").agg(observations=("won", "size"), won=("won", "sum"), lost=("lost", "sum")).reset_index()
hazard["p_win"] = hazard["won"] / hazard["observations"]      # chance of being won in a month at this age
hazard["p_lose"] = hazard["lost"] / hazard["observations"]    # chance of being lost in a month at this age
print(hazard.round(4).to_string(index=False))

# COMMAND ----------

# Step 3. Deal values. Deals won in the window, grouped by how long they took to close.
won = opp[(opp["stage_asof"] == "Won") & (opp["closed_asof"] >= window_start) & (opp["closed_asof"] <= window_end)].copy()
won["cycle_months"] = (won["closed_asof"] - won["created_date"]).dt.days / 30.4
won["cycle_bucket"] = won["cycle_months"].apply(cycle_bucket)

by_cycle = won.groupby("cycle_bucket")["expected"]
values = pd.DataFrame({
    "deals": by_cycle.size(),
    "mean_value": by_cycle.mean(),        # the forecast uses the mean: it is the expected margin of one more win
    "median_value": by_cycle.median(),
    "p25_value": by_cycle.quantile(0.25),
    "p75_value": by_cycle.quantile(0.75),
}).reset_index()
print(values.round(0).to_string(index=False))

# COMMAND ----------

# Step 4. New opportunities per month, by offering, vertical and type.
dim_company = spark.sql(f"select company, region_key, team_key from {MARTS}.dim_company").toPandas()

created = opp[(opp["created_date"] >= window_start) & (opp["created_date"] <= window_end)].copy()
first_win = opp[opp["stage_asof"] == "Won"].groupby("company")["closed_asof"].min()      # when each company became a customer
already_customer = created["company"].map(first_win) < created["created_date"]
created["opp_type"] = np.where(already_customer, "existing_customer", "new_logo")
created = created.merge(dim_company, on="company", how="left")

creation = created.groupby(["region_key", "team_key", "offering", "vertical", "opp_type"]).size().rename("opportunities").reset_index()
creation["per_month"] = creation["opportunities"] / len(months)
print("new opportunities per month:", round(creation["per_month"].sum(), 1))
print(creation.groupby("opp_type")["per_month"].sum().round(1).to_dict())

# COMMAND ----------

# Step 5. Save and check.
save(hazard, "hazard_rates")
save(values, "deal_value_distribution")
save(creation, "creation_rate")

assert ((hazard["p_win"] >= 0) & (hazard["p_lose"] >= 0) & (hazard["p_win"] + hazard["p_lose"] < 1)).all(), "rates must be between 0 and 1"
# In an early window some buckets cannot exist yet (the data starts in 2022, so no deal could have taken 36+ months by 2024).
# That is fine: nb_04 uses the nearest bucket. We only warn.
missing = [b for b in ["0-3", "3-6", "6-12", "12-18", "18-24", "24-36", "36+"] if b not in set(values["cycle_bucket"])]
if missing:
    print("WARNING: no deals closed in these close-time buckets in the window, the nearest bucket is used:", missing)
thin = values[values["deals"] < 20]["cycle_bucket"].tolist()
if thin:
    print("WARNING: fewer than 20 deals in these close-time buckets:", thin)
assert len(values) >= 5 and len(won) >= 100, "too few won deals in the window to measure deal values"
assert 80 <= creation["per_month"].sum() <= 300, "new opportunities per month looks wrong"

summary = {
    "missing_close_time_buckets": missing,
    "window": f"{window_start.date()} to {window_end.date()}",
    "months_in_window": int(len(months)),
    "won_deals_in_window": int(len(won)),
    "p_win_age_00": round(float(hazard.loc[hazard["age_bucket"] == "00", "p_win"].iloc[0]), 4),
    "p_win_age_12_17": round(float(hazard.loc[hazard["age_bucket"] == "12-17", "p_win"].iloc[0]), 4),
    "new_opportunities_per_month": round(float(creation["per_month"].sum()), 1),
}
print(summary)
dbutils.notebook.exit(json.dumps(summary))
