<div align="center">
<img src="img/base_case_outlook.png" alt="Monthly gross margin: actuals and the base-case forecast to December 2028, by layer" width="760"/> <br />

# Gross Margin Outlook 2027-2028

![Badge](https://img.shields.io/badge/Databricks-DE3163?style=for-the-badge&logo=databricks&logoColor=white)
![Badge](https://img.shields.io/badge/Delta_Lake-8A2BE2?style=for-the-badge&logo=delta&logoColor=white)
![Badge](https://img.shields.io/badge/dbt-F37626?style=for-the-badge&logo=dbt&logoColor=white)
![Badge](https://img.shields.io/badge/Python-43B02A?style=for-the-badge&logo=python&logoColor=white)
![Badge](https://img.shields.io/badge/SQL-5B9BD5?style=for-the-badge&logoColor=white)
![Badge](https://img.shields.io/badge/Hex-8A2BE2?style=for-the-badge&logoColor=white)

A gross margin projection built bottom-up from CRM opportunities and realised platform margin,
modelled with dbt, forecast by five plain-pandas notebooks on Databricks, served to a Hex app,
and refreshed by three serverless jobs defined as an Asset Bundle.

**[Open the Hex app](https://app.hex.tech/01a163f8-ca27-778d-b53b-c4897ad7cb97/app/0359UZVhbUjCpZ01ITV0CF/latest)**

</div>

## :bookmark_tabs: Menu

- [Business Problem](#business-problem)
- [Result](#result)
- [Data](#data)
- [From Data Findings to Model](#from-data-findings-to-model)
- [Architecture](#architecture)
- [The Model: Three Layers](#the-model-three-layers)
- [dbt](#dbt)
- [Jobs and Schedule](#jobs-and-schedule)
- [Hex App](#hex-app)
- [Design Decisions](#design-decisions)
- [Honest Limits](#honest-limits)
- [Run It from a Clean Workspace](#run-it-from-a-clean-workspace)
- [Folder Structure](#open_file_folder-folder-structure)
- [Requirements](#exclamation-requirements)
- [Author](#smiley_cat-author)

## Business Problem

Commercial Leadership wants to know where gross margin lands in 2027 and 2028 *if execution stays as it
is*, and where to push to land higher. The sales cycle is long and a won deal needs months to ramp up,
so today's pipeline decides margin a year or two from now. A spreadsheet can answer that once. The
brief asks for more: a projection tool that other analysts, regions and commercial teams can reuse,
that stays fresh, and that explains itself.

This project answers in two parts: the numbers, and the plumbing that keeps them honest. Data lands
untouched in a raw layer, dbt types it, tests it and turns it into facts and dimensions, five small
notebooks simulate the three sources of future margin, and a Hex app lets a leader change the scenario
and see every figure move from the same run.

The work splits into three parts:

- #### Modelling <font color='gray'>(dbt-databricks: staging, intermediate, snapshot, marts, 17 custom tests)</font>
- #### Forecast <font color='gray'>(five notebooks in plain pandas: ramp curve, win and loss rates, installed base, pipeline layers, backtest)</font>
- #### Visualisation <font color='gray'>([Hex app](https://app.hex.tech/01a163f8-ca27-778d-b53b-c4897ad7cb97/app/0359UZVhbUjCpZ01ITV0CF/latest) with scenario, region, team, offering and vertical dropdowns)</font>

## Result

Base case from the latest monthly run (cutoff 31 October 2026, window November 2025 to October 2026):

| EUR m | Nov-Dec 2026 (stub) | FY2027 | FY2028 |
|---|---:|---:|---:|
| Installed base (deals already won) | 556.7 | 3,772.9 | 4,130.7 |
| Open pipeline | 1.8 | 132.3 | 341.2 |
| Future pipeline | 0.6 | 152.8 | 775.4 |
| **Total** | **559.1** | **4,058.1** | **5,247.3** |

FY2026 is 2,894 (2,335 actual for ten months plus the 559 stub). 79% of FY2028 comes from deals that
are already won.

| Scenario | FY2027 | FY2028 | FY2028 vs base |
|---|---:|---:|---:|
| 2025-style execution (the trough) | 3,894.6 | 4,630.6 | -616.8 |
| **Base** (trailing 12 months) | **4,058.1** | **5,247.3** | |
| Deal value +10% | 4,086.6 | 5,359.0 | +111.7 |
| Win rate +10% | 4,084.1 | 5,343.6 | +96.2 |
| New opportunities +10% | 4,073.4 | 5,324.9 | +77.5 |
| Upsell +10% | 4,062.7 | 5,270.9 | +23.6 |
| 2024-style execution (the peak) | 4,135.1 | 5,549.1 | +301.7 |
| All four levers +10% | 4,139.7 | 5,588.3 | +340.9 |

The file has no churn, so the rows above lose nothing from the installed base. Three extra scenarios show what an
**assumed** churn rate would cost (base settings, only `retention_monthly` changes):

| Churn scenario | Margin lost per year | FY2027 | FY2028 | FY2028 vs base |
|---|---:|---:|---:|---:|
| `churn_low` | 1% | 4,030.9 | 5,176.9 | -70.4 |
| `churn_mid` | 3% | 3,976.3 | 5,037.6 | -209.7 |
| `churn_high` | 10% | 3,783.7 | 4,567.0 | -680.3 |

**Backtests** rerun the whole pipeline as if it were October 2024 and October 2025, using only what
was known then. Average miss on total margin in the first twelve months: 8.5% (cutoff 2024) and 4.3%
(cutoff 2025), against 39.0% and 4.5% for a simple trend line. The installed-base layer is within
1.0% and 1.6% of actuals; the pipeline layers move with execution, which is why the scenarios exist.
Months 13 to 24 of the 2024 cutoff miss by 20.7%.

## Data

Two files from the case, held outside the repository because they are confidential.

| | Financials (realised) | Pipeline (CRM opportunities) |
|---|---|---|
| Grain | company x report month | opportunity |
| Rows | 52,144 | 9,231 |
| Entities | 2,075 companies | 4,629 companies |
| Span | February 2022 to October 2026 | created January 2022 to 31 October 2026 |
| Key fields | gross margin, volume | stage (open, won, lost), offering, vertical, expected gross margin in one year, created and closed dates |

Both land unchanged in a Unity Catalog volume and in raw Delta tables (`sql/01_bronze_load.sql`) with
every column kept as text and the headers exactly as in the CSV. Parsing rules (euro strings, missing markers, stage casing) live in dbt,
where they are tested. The row counts are checked against the raw copy on every run.

## From Data Findings to Model

The two files were profiled before anything was built. Each finding below became a rule in dbt or in a
notebook, so the reasoning sits in the code and is checked on every run.

| What the data showed | What it led to | Where |
|---|---|---|
| Amounts and dates arrive as text (`€6,992.68`, `6/1/2024`), missing values as `€ -` and `-` | Cast to decimal and date; the markers become NULL | staging models |
| Stage labels have mixed casing; about 10% of offering and vertical are blank | One spelling per stage; blanks filled from the same company's other deals, the rest kept as `Unknown` | `stg_pipeline__opportunity`, `int_offering_backfill` |
| The two files join cleanly on company; every company with margin has a won deal | Tested on every run, and margin ties to the source within 1 cent | dbt tests |
| Margin starts in the close month or up to two months earlier, never later | Start rule: first margin month for live customers, close month for future deals | `int_company_golive`, `int_deal_start_month` |
| Offering and vertical sit on the deal, margin sits on the company | Company margin is shared across its deals and tested to add back | `int_deal_gm_allocation` |
| Three stages and no history | The pipeline as of any past date is rebuilt from created and closed dates; a snapshot keeps real history from now on | `int_pipeline_asof`, `snapshots/` |
| No region or team columns | Dimensions that hold one `Global` member today | `dim_region`, `dim_team` |
| Win rate by created year seems to improve, only because young deals have closed their fast ones | Bookings are reported by closing date | `fct_bookings` |
| Volume is margin divided by a take rate that jumps at random | Volume is derived from margin at the portfolio take rate, not modelled | `nb_05` |
| Real margin at month 12 is 0.73 of the CRM expectation, in every cohort | The ramp curve is measured from realised margin | `nb_01` |
| Customers follow the same curve shape at different levels | Start from each customer's real margin and scale growth by their last three months | `nb_03` |
| Open deals carry placeholder values (median €1,250) | A win is valued at the average of won deals with the same cycle length | `nb_02`, `nb_04` |
| Win rate barely moves by offering or vertical but falls with deal age; 68% of open deals are older than a year | A monthly win and loss chance by age group | `nb_02`, `nb_04` |
| Conversion broke in late 2024 and recovered in 2026 | Base window of the last 12 months, plus 2024-style and 2025-style scenarios | `seeds/scenarios.csv` |
| No churn, gaps or negative months in the file | A test that fails on negatives and warns on gaps; a retention parameter and three churn scenarios | dbt tests, `nb_03` |
| The past pipeline can be rebuilt for any date | Backtests from October 2024 and October 2025 | `nb_05` |

## Architecture

```mermaid
flowchart LR
    SRC[("Case files<br/>financials + pipeline<br/>(Salesforce + platform in production)")]
    subgraph jobs["Databricks jobs, serverless (Asset Bundle)"]
        direction LR
        J1["fca_daily_refresh<br/>06:00 UTC<br/>load raw, dbt build"]
        J2["fca_monthly_forecast<br/>5th, 07:00 UTC<br/>every scenario + 2 backtests"]
        J3["fca_scenario_run<br/>on demand<br/>notebooks 1 to 5"]
        J2 --> J3
    end
    subgraph uc["Unity Catalog: workspace"]
        direction LR
        RAW[("adyen_finance_raw<br/>landing volume + raw Delta")]
        STG["adyen_finance_staging<br/>typed, tested, 8 intermediate models"]
        SNAP[("adyen_finance_snapshots<br/>opportunity history")]
        MART[("adyen_finance_marts<br/>dims, facts, forecast, backtest,<br/>scenario parameters")]
        RAW --> STG --> MART
        STG --> SNAP
    end
    HEX["Hex app<br/>scenario, region, team, offering, vertical"]
    SRC --> RAW
    J1 -.-> STG
    J3 -.-> MART
    MART --> HEX
```

```
notebooks/   the forecast engine (plain pandas, Databricks notebook-source format)
dbt/         staging -> intermediate -> snapshot -> marts, tests, seeds
sql/         the raw-layer load statements
```

## The Model: Three Layers

Margin in any future month is the sum of three things, each simulated separately so each can be
explained, tested and stressed on its own.

| Layer | What it is | How it is computed | FY2028 |
|---|---|---|---:|
| **Installed base** | the 2,720 deals already won | expected margin x a ramp curve measured on realised data, anchored on each company's last actual month | 4,130.7 |
| **Open pipeline** | the 3,200 opportunities still open | each month: chance it is still open x chance of a win at its age x deal value x ramp | 341.2 |
| **Future pipeline** | opportunities not created yet (about 160 a month) | the same win rates, values and ramp, applied to new opportunities at the recent creation rate | 775.4 |

Five notebooks do the work. Each starts with the same parameter widgets, reads `adyen_finance_staging` plus the company
dimension and its own run's tables in `adyen_finance_marts`, writes only `adyen_finance_marts`, and ends with assertion cells.

| Notebook | What it does |
|---|---|
| `nb_01_ramp_curve` | realised margin divided by expected margin, by months live, per offering; month 12 comes out at 0.73, not 1.0 |
| `nb_02_hazard_and_values` | monthly win and loss chance by opportunity age; value of won deals by sales-cycle bucket; new opportunities per month |
| `nb_03_installed_base` | every won deal times its ramp, month by month; explains 99.2% of the cutoff month |
| `nb_04_pipeline_layers` | walks open and future opportunities forward month by month |
| `nb_05_assemble_and_backtest` | stacks the layers, derives volume at the portfolio take rate, scores backtests, adds the trend benchmark |

`nb_00_load_bronze` and `nb_list_runs` are the job helpers: load the raw files, and list the scenarios
the monthly job should run.

## dbt

Staging types and cleans, intermediate models build the pieces the forecast needs, a snapshot records
opportunity state, and the marts are what Hex reads. 17 custom SQL tests plus not-null, unique,
relationship and accepted-value tests guard the invariants.

| Layer | Models | Notes |
|---|---|---|
| Staging | `stg_financials__company_month`, `stg_pipeline__opportunity` | typed, placeholder flag on open-deal values |
| Intermediate | company spine, offering back-fill, sequenced deals, go-live, deal start month, margin allocation, as-of pipeline, closed window | eight models, tested |
| Snapshot | `snapshot_opportunity` | history of stage, value and close date |
| Marts | `dim_company`, `dim_date`, `dim_opportunity`, `dim_region`, `dim_team`, `fct_bookings`, `fct_gross_margin_monthly`, `fct_pipeline_snapshot` | monthly margin reconciles to the source to the cent |
| Seeds | `region_team`, `scenarios` | one `Global` row today; the eleven scenarios of the monthly run |

```sql
-- dbt/fca_gm_outlook/tests/assert_allocation_adds_back_to_company_gm.sql
-- Fails if sharing a company's margin among its deals loses or adds margin
with allocated as (
    select company, report_month, sum(allocated_gm) as allocated_gm
    from {{ ref('int_deal_gm_allocation') }}
    group by company, report_month
)
select coalesce(a.company, f.company) as company, a.allocated_gm, f.gross_margin
from allocated a
full outer join {{ ref('stg_financials__company_month') }} f
    on a.company = f.company and a.report_month = f.report_month
where a.company is null or f.company is null
   or abs(a.allocated_gm - cast(f.gross_margin as double)) > 0.01
```

All 78 tests pass with no warnings: 17 custom and 61 built-in (21 on staging, 26 on intermediate, 1 on the snapshot, 30 on the marts).

## Jobs and Schedule

Three jobs, one Asset Bundle (`databricks.yml`), serverless compute.

| Job | Schedule (UTC) | What it does |
|---|---|---|
| `fca_daily_refresh` | every day 06:00 | loads new raw files, then `dbt build`; about 2 minutes |
| `fca_monthly_forecast` | 5th of the month 07:00 | lists the scenarios, then runs `fca_scenario_run` for each of the eleven scenarios and both backtests, two at a time; about 38 minutes when measured with eight scenarios |
| `fca_scenario_run` | on demand | notebooks 1 to 5 for one scenario, one cutoff and one measurement window |

The cutoff is automatic: the last day of the latest report month, so scheduled runs roll forward by
themselves. A failed job sends an e-mail. "Real time" here means always fresh (daily), re-runnable on
demand and self-serve in the app, not streaming.

## Hex App

Published from the author's personal Hex workspace and shared by public link, reading only `adyen_finance_marts`:

**[Open the Hex app](https://app.hex.tech/01a163f8-ca27-778d-b53b-c4897ad7cb97/app/0359UZVhbUjCpZ01ITV0CF/latest)**
Seven inputs (`run_id`, `scenario_id`, `region`, `team`, `offering`, `vertical`, `min_age_months`; five of them
dropdowns), 13 SQL cells, 5 charts and 9 tables. Hex holds no logic: every cell is one SQL query on the marts.

Everything shows the latest run by default and can be pointed at an older `run_id`. The charts use one soft
palette (blue for actuals, green for customers already live, amber for open deals, violet for new deals) and
the axes show short amounts such as 500m and 5.5bn.

## Design Decisions

**1. Three additive layers, not one trend line.** A trend on total margin is accurate on a smooth
series and is kept as the benchmark, but it cannot say where margin comes from or what a change would
do. Three layers answer both and each one has its own lever.

**2. The stated expected margin is calibrated, never trusted.** Realised month-12 margin is 0.73 of the
expected figure on single-deal customers, the same across cohorts, so the ramp is measured on realised
data. On open opportunities the field is mostly a placeholder (median EUR 1,250 against EUR 113k on won
deals), so open deals are valued from the deals won in the window, by sales-cycle bucket.

**3. "Current execution" is a window, shown against two others.** The base case uses the trailing twelve
months. Conversion broke in late 2024 and recovered through 2026, so a 2024-style and a 2025-style
window are run as scenarios. The gap between them (about EUR 0.9bn in FY2028) is bigger than any single
lever, which is the message for leadership.

**4. Win and loss chance depend on age.** For every month of the window, every open opportunity is
classed as won, lost or still open; grouped by age that gives the monthly chance of each (about 6% win
in the first months, about 1% after a year, and deals older than a year are more likely lost than won).
A flat win rate would overvalue a pipeline in which 68% of deals are older than twelve months.

**5. Volume is derived, not forecast.** Volume is margin divided by a take rate that changes at random
row by row, so it carries no information beyond margin. It is derived at the portfolio take rate
(0.756%).

**6. Plain pandas, on purpose.** The data is small (52k rows, 9k opportunities), and every line has to be
explainable, so the notebooks use explicit loops over months, at most three short functions each, no
classes, no UDFs.

**7. Every run is self-contained and replaces only its own rows.** One run of notebooks 1 to 5 is one
scenario at one cutoff and window; results carry `run_id` and `scenario_id` and are written with a
`replaceWhere` on exactly those two keys, so reruns never double count and runs never overwrite each other.
Scenarios and backtests are the same code with different parameters.

**8. Region and team are keys that resolve to `Global`.** The data has neither, so every mart carries
`region_key` and `team_key` already. When Salesforce account fields arrive, rates are estimated per cell
with at least 100 closed deals in the window and fall back to the global rate otherwise.

## Honest Limits

- **No region or team in the data.** The app is built for them; today they all read `Global`.
- **No stage history.** Only created and closed dates exist, so past pipeline states are rebuilt. The
  snapshot table records true history from the first run onward; production should use
  Salesforce opportunity field history.
- **No churn.** Every customer reports every month, so the forecast has no downside from the installed
  base. A retention parameter exists and is 1 in the base case; the three churn scenarios above use assumed
  rates (1%, 3%, 10% a year), not rates estimated from this data.
- **The future pipeline is the soft spot.** It is 15% of FY2028 and assumes creation stays near 160 a month.
- **Pipeline layers follow execution.** In backtests they miss when execution changes after the cutoff;
  the scenarios exist to bracket that.
- **The base window includes October 2026**, the best month in the data (151 wins against 70 to 90 in a normal month).
  A window that ends one month earlier gives about EUR 5,131m for FY2028, 117m lower (a local recomputation, not a stored run).
- **The 2024-style scenario is generous to very old deals.** In 2024 no opportunity could be older than about 34 months, so
  today's 556 deals older than three years borrow the rates of younger deals. About EUR 56m of its +302m rests on that.
- **The monthly job takes about 38 minutes** because ten runs execute two at a time. Raising the concurrency
  is a one-line change; at much larger volumes the loops would move to Spark.
- **Hex scheduled runs need a paid plan.** The app auto-refreshes results older than 24 hours instead of
  running at 08:00 UTC.
- **The workspace is a Databricks Free Edition account.** Fine for this volume, not a production setup.

## Run It from a Clean Workspace

1. **Workspace and CLI**: a Databricks workspace with Unity Catalog and a serverless SQL warehouse;
   install the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) and run `databricks auth login`.
   No token is stored in the repo.
2. **Schemas**: create `adyen_finance_raw`, `adyen_finance_staging`, `adyen_finance_marts` and
   `adyen_finance_snapshots` in the `workspace` catalog, and a volume `adyen_finance_raw.landing` holding
   the two source files as `financials.csv` and `pipeline.csv`.
3. **Deploy and run**
   ```bash
   databricks bundle validate
   databricks bundle deploy -t dev                     # creates the three jobs, schedules unpaused
   databricks bundle run fca_daily_refresh             # raw load + dbt build
   databricks bundle run fca_monthly_forecast          # every scenario and both backtests
   ```
4. **dbt locally** (optional): from `dbt/fca_gm_outlook`, `dbt build --profiles-dir .`; the profile signs in
   through the browser.
5. **One scenario by hand**: run `fca_scenario_run` with parameters, for example
   `--params scenario_id=win_plus20,lever_win_rate=1.2,run_id=<latest run id>`. Give it its own `scenario_id` and the run id of the
   latest monthly run: it then shows up as one more row in the app. A hand run named `base` would become the app's default view.
6. **Hex** (optional): add a Databricks connection to the warehouse and build the pages from SQL cells on
   `adyen_finance_marts`, with the seven inputs above every cell that uses them. The published app shows the result.

## :open_file_folder: Folder Structure

```
.
├── databricks.yml                     # the Asset Bundle: three jobs, variables, dev target
├── notebooks/
│   ├── nb_00_load_bronze.py           # raw load (job task)
│   ├── nb_01_ramp_curve.py            # ramp curve
│   ├── nb_02_hazard_and_values.py     # win and loss rates, deal values, creation rate
│   ├── nb_03_installed_base.py        # layer 1
│   ├── nb_04_pipeline_layers.py       # layers 2 and 3
│   ├── nb_05_assemble_and_backtest.py # assemble, volume, backtests, benchmark
│   └── nb_list_runs.py                # scenarios for the monthly job
├── dbt/fca_gm_outlook/
│   ├── models/staging/                # typed and cleaned sources
│   ├── models/intermediate/           # eight building-block models
│   ├── models/marts/                  # dims and facts
│   ├── snapshots/                     # opportunity history
│   ├── seeds/                         # region_team, scenarios
│   ├── tests/                         # 17 custom SQL tests
│   └── macros/                        # cutoff date, schema routing
├── sql/                               # raw-layer load statements
├── img/                               # README image
└── README.md
```

## :exclamation: Requirements

- Databricks workspace (Free Edition is enough) and the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/)
- `uv` for local Python, `dbt-core` with `dbt-databricks` for local dbt runs
- Hex account for the app

## :smiley_cat: Author

- [@begussimo](https://github.com/begussimo)

The case data belongs to the company that issued the case and is not part of this repository.
