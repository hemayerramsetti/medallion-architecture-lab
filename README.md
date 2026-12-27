# Yahoo Finance stock bars with Spark and Delta Lake

## What is medallion architecture?

Medallion architecture organizes data into three layers. Each layer has a different job: keep a copy of what arrived, make the data reliable, then shape it for a specific use. In this lab, each layer writes to managed Delta tables in Databricks.

![Yahoo Finance data flows into Bronze snapshots, then Silver daily bars, then Gold monthly summaries.](docs/images/medallion-flow.svg)

| Layer | What it does in this lab |
| --- | --- |
| **Bronze: capture** | Fetch daily bars from Yahoo Finance and store one snapshot per ticker in the batch. Keep the batch ID so you can replay the same input later without fetching it again. |
| **Silver: clean and validate** | Parse the snapshots into daily rows, remove exact duplicates, and check dates, prices, and volume. Valid bars go into Silver; rejected rows go into a separate quarantine table with a reason. |
| **Gold: summarize** | Roll up the accepted daily bars by ticker and month, and flag the days when the 50-session average close crosses the 200-session average. Use the monthly table to compare observed trading sessions, price ranges, trading volume, and the change from the first available close to the last. |

For example, a daily bar that passes validation contributes to the monthly summary. The lab’s optional test bar has negative volume, so Silver records it in quarantine and Gold never sees it.

![A valid AAPL bar goes to Silver and contributes to Gold; the negative-volume test bar goes to quarantine.](docs/images/silver-quality-check.svg)

[Databricks guide to medallion architecture](https://docs.databricks.com/aws/en/lakehouse/medallion)

## Run on Databricks Free Edition

New to Databricks? [Sign up for Databricks Free Edition](https://signup.databricks.com/?provider=DB_FREE_TIER&utm_source=github&utm_medium=video&utm_campaign=DataExpert) to run this lab in your own workspace.

Bronze downloads daily bars from Yahoo Finance on Databricks serverless compute, so it needs outbound access to Yahoo. [Free Edition limits outbound access](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations), and Yahoo can throttle requests.

### Set up

1. Open this repo in a Databricks Git folder. If you are setting up the files individually, [import](https://docs.databricks.com/aws/en/notebooks/notebook-export-import) the five numbered files as notebooks. Keep `fetch_yahoo.py`, `stock_rules.py`, and `inline_checks.py` in the same folder as [Python workspace files](https://docs.databricks.com/aws/en/files/workspace-modules).
2. Choose a Unity Catalog schema where you can create tables. On Free Edition, `workspace` and `default` work.

Bronze installs `yfinance==1.9.0` itself. The other notebooks have no extra dependencies.

### Launch

1. Open [`00_run_pipeline`](00_run_pipeline.py), select **Serverless** compute, and run the first Python cell to show the widgets.
2. Check the settings, and use a `prefix` that has no tables yet:

| Widget | Default |
| --- | --- |
| `catalog`, `schema` | The active catalog and schema |
| `prefix` | `stock_hw1` |
| `symbols` | `AAPL,MSFT,NVDA` |
| `start`, `end` (exclusive) | `2024-01-02`, `2026-01-01` (about 500 sessions per ticker) |
| `run_checks` | `yes`: also run `04_verify` and write `evidence.md` |

3. Choose **Run all**. The driver stops at the first stage that fails.

| Notebook | What it does | Managed Delta tables |
| --- | --- | --- |
| [Bronze](01_bronze.py) | Fetches Yahoo Finance data and returns the batch ID. | `<prefix>_bronze` |
| [Silver](02_silver.py) | Validates that batch, quarantines rejects, and merges accepted bars. | `<prefix>_silver`, `<prefix>_quarantine` |
| [Gold](03_gold.py) | Rebuilds the monthly summary and the crossover events from Silver. | `<prefix>_gold_monthly`, `<prefix>_gold_crossovers` |
| [Verify](04_verify.py) | Checks the published tables, replays Silver and Gold, and runs the inline checks. | None of its own |

[`stock_rules.py`](stock_rules.py) holds the Silver and Gold logic, and [`inline_checks.py`](inline_checks.py) runs that same logic on rows built in memory. [`lake-flow.md`](lake-flow.md) shows where accepted and rejected rows go.

### Replay

To replay a snapshot by hand, run Silver with the same `batch_id`, then Gold. You don't need another Yahoo request. Replaying an older batch can restore older values for overlapping keys. `04_verify` does this replay and compares the tables before and after. You can run it alone by setting `batch_id`.

## Rules

Silver collapses exact duplicates, then gives each rejected row the first reason that applies: the baseline checks (`missing_or_unparseable_record`, `invalid_session_date`, `invalid_ohlcv`), `weekend_session`, `fractional_volume`, and finally `conflicting_bar_key` among the rows that are left. A zero-volume bar is accepted and counted in the batch's `zero_volume` warning. Silver does not check for holidays or missing sessions.

Silver run on its own also defaults to a demo that quarantines a test row with negative volume and shows Delta rejecting a direct invalid write. The driver sets `inject_bad_bar` and `run_storage_lab` to `no`.

Gold's monthly table reports observed session count, price range, total volume, and the percentage change from the first to the last available close. A month can be partial, and the price change excludes dividends. The crossover table has one row for each session where the 50-session average close moves above (`golden_cross`) or below (`death_cross`) the 200-session average. The first session that can signal is a ticker's 201st.

Check the [yfinance usage notice](https://pypi.org/project/yfinance/) and Yahoo's terms before sharing the data.

## Compare file layouts (optional)

Open Silver on its own, set `batch_id`, set `run_storage_lab` to `yes`, and run the notebook. It drops and rebuilds `<prefix>_bench_plain` and `<prefix>_bench_month` using the selected batch's accepted bars. Use a dedicated lab prefix.

Compare active file counts and bytes before and after `OPTIMIZE`, then inspect the physical plans for the same month filter on both layouts. The notebook checks that the layouts contain identical rows. Automatic compaction can leave `OPTIMIZE` with nothing to merge. If your workspace does not allow `OPTIMIZE`, leave the exercise off.

References: [Delta constraints](https://docs.databricks.com/aws/en/tables/constraints) and [`OPTIMIZE`](https://docs.databricks.com/aws/en/sql/language-manual/delta-optimize).
