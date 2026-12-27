"""Silver and Gold logic shared by the pipeline notebooks and the inline checks.

Silver and Gold call these functions on the live tables. inline_checks.py calls the same
functions on rows built in memory, so the checks exercise the code that the pipeline runs.
"""

from pyspark.sql import functions as F, Window

PRICES = ("open", "high", "low", "close", "volume")
KEY = ("source", "symbol", "bar_interval", "bar_date")
COLUMNS = (*KEY, *PRICES)
SERIES = ("source", "symbol", "bar_interval")

BAR_SCHEMA = "array<struct<date:string,open:double,high:double,low:double,close:double,volume:double>>"

_finite = " AND ".join(f"abs({name}) <= 1.7976931348623157E308D" for name in PRICES)
# Row-level OHLCV rule. Silver's Delta CHECK constraint uses the same expression.
VALID_OHLCV = f"""
  {_finite}
  AND open > 0 AND high > 0 AND low > 0 AND close > 0 AND volume >= 0
  AND high >= greatest(open, close, low)
  AND low <= least(open, close, high)
"""

YAHOO_DAILY = "source = 'yahoo' AND bar_interval = '1d'"
# The weekend rule names these tickers because some Yahoo series, such as BTC-USD, trade all week.
WEEKEND = f"""{YAHOO_DAILY} AND symbol IN ('AAPL', 'MSFT', 'NVDA')
              AND dayofweek(bar_date) IN (1, 7)"""
FRACTIONAL_VOLUME = f"{YAHOO_DAILY} AND volume % 1.0D <> 0"
ZERO_VOLUME = f"{YAHOO_DAILY} AND volume = 0"


def parse_batch(batch):
    """Turn Bronze snapshots into one row per bar. Unreadable payloads become one flagged row."""
    return (
        batch.withColumn("record", F.explode_outer(F.from_json("payload", BAR_SCHEMA)))
        .select("source", "symbol", "bar_interval", "requested_from", "requested_to_exclusive",
                F.col("record").isNull().alias("missing_record"),
                F.col("record.date").alias("raw_date"),
                *(F.col(f"record.{name}").alias(name) for name in PRICES))
        .withColumn("bar_date", F.expr("try_cast(raw_date AS DATE)"))
    )


def classify_bars(bars):
    """Collapse exact duplicates and give each rejected row one reject_reason (null = accepted).

    The first matching rule wins: baseline checks, weekend, then fractional volume. Conflicts
    are counted only among the rows that pass all of those.
    """
    classified = bars.dropDuplicates().withColumn(
        "reject_reason",
        F.when(F.col("missing_record"), F.lit("missing_or_unparseable_record"))
         .when(~F.coalesce(F.expr("""
             raw_date = CAST(bar_date AS STRING)
             AND bar_date >= CAST(requested_from AS DATE)
             AND bar_date < CAST(requested_to_exclusive AS DATE)
         """), F.lit(False)), F.lit("invalid_session_date"))
         .when(~F.coalesce(F.expr(VALID_OHLCV), F.lit(False)), F.lit("invalid_ohlcv"))
         .when(F.expr(WEEKEND), F.lit("weekend_session"))
         .when(F.expr(FRACTIONAL_VOLUME), F.lit("fractional_volume"))
    )
    return classified.withColumn(
        "valid_versions",
        F.sum(F.col("reject_reason").isNull().cast("int")).over(Window.partitionBy(*KEY)),
    ).withColumn(
        "reject_reason",
        F.when(F.col("reject_reason").isNull() & (F.col("valid_versions") > 1),
               F.lit("conflicting_bar_key")).otherwise(F.col("reject_reason"))
    )


def accepted_bars(classified):
    return classified.where("reject_reason IS NULL").select(*COLUMNS)


def count_warnings(accepted):
    """Return one row, (warning, bars). The count is 0 when no accepted bar has zero volume."""
    return accepted.agg(F.count_if(F.expr(ZERO_VOLUME)).alias("bars")).select(
        F.lit("zero_volume").alias("warning"), "bars"
    )


def monthly_sql(relation):
    """Monthly rollup query over a table or view of accepted bars."""
    return f"""
WITH monthly AS (
  SELECT
    source, symbol, bar_interval, trunc(bar_date, 'MONTH') AS bar_month,
    min(bar_date) AS first_session, max(bar_date) AS last_session,
    count(*) AS observed_sessions,
    min_by(open, bar_date) AS first_open,
    max(high) AS period_high,
    min(low) AS period_low,
    min_by(close, bar_date) AS first_close,
    max_by(close, bar_date) AS last_close,
    sum(volume) AS total_volume
  FROM {relation}
  GROUP BY source, symbol, bar_interval, trunc(bar_date, 'MONTH')
)
SELECT *,
  CASE WHEN observed_sessions > 1
    THEN 100.0 * (last_close / first_close - 1.0)
  END AS close_change_pct
FROM monthly
"""


def daily_smas(bars):
    """Add session_number, both SMAs, and the previous session's SMAs to accepted daily bars.

    An SMA is null until its window is full. Averages use DECIMAL because the crossover rule
    depends on exact ties: averaging the same DOUBLE price over 50 and 200 rows can round
    differently and look like a cross. Ten decimal places cover Yahoo's prices, and
    avg() adds four more, enough to hold a division by 50 or 200 exactly.
    """
    series = Window.partitionBy(*SERIES).orderBy("bar_date")
    exact_close = F.col("close").cast("decimal(28,10)")

    def sma(sessions):
        window = series.rowsBetween(1 - sessions, Window.currentRow)
        return F.when(F.col("session_number") >= sessions, F.avg(exact_close).over(window))

    return (
        bars.select(*COLUMNS)
        .withColumn("session_number", F.row_number().over(series))
        .withColumn("sma_50", sma(50))
        .withColumn("sma_200", sma(200))
        .withColumn("prev_sma_50", F.lag("sma_50").over(series))
        .withColumn("prev_sma_200", F.lag("sma_200").over(series))
    )


def find_crossovers(smas):
    """Keep the sessions where the 50-session SMA crosses the 200-session SMA.

    Comparisons with a null SMA are not true, so sessions 1 to 200 can never signal.
    """
    return (
        smas.withColumn(
            "signal_type",
            F.when(F.expr("prev_sma_50 <= prev_sma_200 AND sma_50 > sma_200"), F.lit("golden_cross"))
             .when(F.expr("prev_sma_50 >= prev_sma_200 AND sma_50 < sma_200"), F.lit("death_cross"))
        )
        .where("signal_type IS NOT NULL")
        .select(*KEY, F.col("sma_50").cast("double").alias("sma_50"),
                F.col("sma_200").cast("double").alias("sma_200"), "signal_type")
    )
