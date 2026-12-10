# Databricks notebook source
# MAGIC %md
# MAGIC # nb_04 Pipeline layers
# MAGIC
# MAGIC **Question:** how much margin will come from deals we have **not won yet**?
# MAGIC
# MAGIC Two layers, one method.
# MAGIC * **Open pipeline:** the opportunities that are open at the cutoff.
# MAGIC * **Future pipeline:** opportunities that will be created in the coming months, at the same pace as in the window (nb_02).
# MAGIC   It includes opportunities on existing customers (upsells), so upsells are not counted a second time anywhere.
# MAGIC
# MAGIC **The method, month by month, for one opportunity (or a group of identical ones)**
# MAGIC 1. Look up its age. The win rate and loss rate for that age come from nb_02.
# MAGIC 2. `wins this month = still open x win rate`. Those wins earn `deal value x ramp curve` from this month on.
# MAGIC 3. `still open = still open x (1 - win rate - loss rate)`, and everything is one month older.
# MAGIC
# MAGIC The deal value depends on how long the deal took to close, so a win at an old age gets the (much lower) value of long-cycle deals.
# MAGIC
# MAGIC **Reads:** `stg_pipeline__opportunity`, `int_offering_backfill`, `dim_company`, `hazard_rates`, `deal_value_distribution`, `creation_rate`, `ramp_curve`
# MAGIC  |  **Writes:** `forecast_layer_open_pipeline`, `forecast_layer_future_pipeline`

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
lever_win = float(dbutils.widgets.get("lever_win_rate"))
lever_value = float(dbutils.widgets.get("lever_deal_value"))
lever_creation = float(dbutils.widgets.get("lever_creation_rate"))
lever_upsell = float(dbutils.widgets.get("lever_upsell_rate"))

cutoff_text = dbutils.widgets.get("cutoff_date")
if cutoff_text == "auto":
    cutoff_text = str(spark.sql(f"select last_day(max(report_month)) from {STAGING}.stg_financials__company_month").first()[0])
cutoff = pd.Timestamp(cutoff_text)                                   # last day of the cutoff month
cutoff_month = cutoff.to_period("M").to_timestamp()                  # first day of the cutoff month

print("run", run_id, "| scenario", scenario_id, "| cutoff", cutoff.date(), "| levers: win", lever_win, "value", lever_value,
      "creation", lever_creation, "upsell", lever_upsell)

# COMMAND ----------

# Step 1. Read what nb_01 and nb_02 produced for this run, and the opportunities as they were on the cutoff date.
mine = f"where run_id = '{run_id}' and scenario_id = '{scenario_id}'"       # only the rows of this run and scenario
hazard = spark.sql(f"select * from {MARTS}.hazard_rates {mine}").toPandas()
values = spark.sql(f"select * from {MARTS}.deal_value_distribution {mine}").toPandas()
creation = spark.sql(f"select * from {MARTS}.creation_rate {mine}").toPandas()
ramp = spark.sql(f"select * from {MARTS}.ramp_curve {mine}").toPandas()

opp = spark.sql(f"""
    select o.opportunity_id, o.company, o.stage, o.created_date, o.closed_date, b.offering, b.vertical,
           c.region_key, c.team_key
    from {STAGING}.stg_pipeline__opportunity o
    join {STAGING}.int_offering_backfill b using (opportunity_id)
    join {MARTS}.dim_company c on c.company = o.company
""").toPandas()
opp["created_date"] = pd.to_datetime(opp["created_date"])
opp["closed_date"] = pd.to_datetime(opp["closed_date"])
opp = opp[opp["created_date"] <= cutoff]
closed_by_cutoff = opp["closed_date"].notna() & (opp["closed_date"] <= cutoff)    # closed later = still open at the cutoff
open_opps = opp[~closed_by_cutoff].copy()
open_opps["age"] = (cutoff.year * 12 + cutoff.month) - (open_opps["created_date"].dt.year * 12 + open_opps["created_date"].dt.month)
print("open opportunities at cutoff:", len(open_opps), "| oldest:", int(open_opps["age"].max()), "months")

# COMMAND ----------

def age_bucket(age):
    """Group the age of an opportunity (months since it was created). Same buckets as nb_02."""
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
    """Group the time a deal took to close (months). Same buckets as nb_02."""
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


def walk_pipeline(count, age_first_month, first_month, ramp_key):
    """Follow `count` identical opportunities that are open in horizon month `first_month`, at age `age_first_month`.
    Returns the expected margin in every horizon month and the expected number of wins in every horizon month."""
    margin = np.zeros(horizon)
    wins = np.zeros(horizon)
    still_open = count
    for k in range(first_month, horizon + 1):
        age = age_first_month + (k - first_month)
        bucket = age_bucket(age)
        won_now = still_open * p_win[bucket]
        still_open = still_open * (1 - p_win[bucket] - p_lose[bucket])
        value = value_by_cycle[cycle_bucket(age)]                  # a deal won at this age took this long to close
        wins[k - 1] += won_now
        margin[k - 1:] += won_now * value * ramp_array[ramp_key][: horizon - k + 1]   # earns from the win month on
    return margin, wins

# COMMAND ----------

# Step 2. Turn the tables from nb_01 and nb_02 into simple lookups, and apply the levers.
AGE_BUCKETS = ["00", "01", "02", "03-05", "06-11", "12-17", "18-23", "24-35", "36-47", "48+"]
CYCLE_BUCKETS = ["0-3", "3-6", "6-12", "12-18", "18-24", "24-36", "36+"]

# An age that was never seen in the window (for example 48+ in an older window) uses the nearest younger age.
rates = hazard.set_index("age_bucket").reindex(AGE_BUCKETS).ffill()
p_lose = rates["p_lose"].to_dict()
p_win = np.minimum(rates["p_win"] * lever_win, 1 - rates["p_lose"]).to_dict()      # win + loss can never exceed 100%

value_by_cycle = (values.set_index("cycle_bucket").reindex(CYCLE_BUCKETS)["mean_value"].ffill().bfill() * lever_value).to_dict()

ramp_array = {name: curve.sort_values("months_live")["ratio"].values for name, curve in ramp.groupby("offering")}

# COMMAND ----------

# Step 3. Open pipeline. Every opportunity that is open at the cutoff walks forward from next month.
results = {"open_pipeline": {}, "future_pipeline": {}}      # (region, team, offering, vertical, type) -> [margin by month, wins by month]

for row in open_opps.itertuples():
    key = (row.region_key, row.team_key, row.offering, row.vertical, "open_at_cutoff")
    ramp_key = row.offering if row.offering in ("Enterprise", "Platforms") else "All"      # unknown offering: pooled curve
    margin, wins = walk_pipeline(1.0, row.age + 1, 1, ramp_key)
    old_margin, old_wins = results["open_pipeline"].get(key, (np.zeros(horizon), np.zeros(horizon)))
    results["open_pipeline"][key] = (old_margin + margin, old_wins + wins)

# COMMAND ----------

# Step 4. Future pipeline. Opportunities created in horizon month c start at age 0 in that month.
for row in creation.itertuples():
    created_per_month = row.per_month * lever_creation
    if row.opp_type == "existing_customer":
        created_per_month = created_per_month * lever_upsell
    key = (row.region_key, row.team_key, row.offering, row.vertical, row.opp_type)
    ramp_key = row.offering if row.offering in ("Enterprise", "Platforms") else "All"
    total_margin, total_wins = np.zeros(horizon), np.zeros(horizon)
    for c in range(1, horizon + 1):
        margin, wins = walk_pipeline(created_per_month, 0, c, ramp_key)
        total_margin += margin
        total_wins += wins
    results["future_pipeline"][key] = (total_margin, total_wins)

# COMMAND ----------

# Step 5. Save one row per group and month.
summary = {}
for layer, table in [("open_pipeline", "forecast_layer_open_pipeline"), ("future_pipeline", "forecast_layer_future_pipeline")]:
    rows = []
    for key, (margin, wins) in results[layer].items():
        for k in range(horizon):
            rows.append((*key, cutoff_month + pd.DateOffset(months=k + 1), margin[k], wins[k]))
    out = pd.DataFrame(rows, columns=["region_key", "team_key", "offering", "vertical", "opp_type", "month", "gm", "expected_wins"])

    out_to_save = out.copy()
    out_to_save["month"] = out_to_save["month"].dt.date
    out_to_save.insert(0, "scenario_id", scenario_id)
    out_to_save.insert(0, "run_id", run_id)
    out_to_save["cutoff_date"] = cutoff.date()
    for col in out_to_save.columns:
        if out_to_save[col].dtype.kind == "i":                  # whole numbers are always written as 64-bit, like the table
            out_to_save[col] = out_to_save[col].astype("int64")
    full_name = f"{MARTS}.{table}"
    writer = spark.createDataFrame(out_to_save).write.mode("overwrite")
    if spark.catalog.tableExists(full_name):
        writer = writer.option("replaceWhere", f"run_id = '{run_id}' AND scenario_id = '{scenario_id}'")
    writer.saveAsTable(full_name)

    by_year = out.groupby(out["month"].dt.year)["gm"].sum() / 1e6
    first_12 = out[out["month"] <= cutoff_month + pd.DateOffset(months=12)]
    summary[layer] = {
        "gm_by_year_m": {str(k): round(float(v), 1) for k, v in by_year.items()},
        "expected_wins_next_12_months": round(float(first_12["expected_wins"].sum()), 0),
        "gm_last_month_m": round(float(out[out["month"] == out["month"].max()]["gm"].sum()) / 1e6, 2),
        "gm_first_month_m": round(float(out[out["month"] == out["month"].min()]["gm"].sum()) / 1e6, 2),
    }
print(json.dumps(summary, indent=1))

# COMMAND ----------

# Step 6. Check.
open_wins = summary["open_pipeline"]["expected_wins_next_12_months"]
future_wins = summary["future_pipeline"]["expected_wins_next_12_months"]
assert 100 <= open_wins <= 900, "expected wins from the open pipeline look wrong"
assert 100 <= future_wins <= 900, "expected wins from future opportunities look wrong"
assert summary["future_pipeline"]["gm_last_month_m"] > summary["future_pipeline"]["gm_first_month_m"], "the future layer should grow"
assert summary["open_pipeline"]["gm_last_month_m"] > summary["open_pipeline"]["gm_first_month_m"], "the open layer should grow as wins ramp up"

summary["open_opportunities_at_cutoff"] = int(len(open_opps))
dbutils.notebook.exit(json.dumps(summary))
