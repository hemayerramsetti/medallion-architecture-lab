"""Checks on rows built in memory, for cases that live Yahoo data may not contain.

They call the same functions as Silver and Gold (stock_rules.py) and never read or write a table.
run_inline_checks(spark) raises AssertionError on a wrong result and returns
(title, note, header, rows) sections for the evidence report.
"""

import json
from datetime import date, timedelta

from stock_rules import (accepted_bars, classify_bars, count_warnings, daily_smas, find_crossovers,
                         monthly_sql, parse_batch)


def bar(day, volume, close=101.0):
    return dict(date=day, open=100.0, high=max(102.0, close), low=min(99.0, close),
                close=close, volume=volume)


# (case, symbol, bars, expected outcomes). 2025-03-01 was a Saturday.
SILVER_CASES = [
    ("Weekend bar with fractional volume", "AAPL", [bar("2025-03-01", 1200.5)], ["weekend_session"]),
    ("Sunday bar with whole volume", "AAPL", [bar("2025-03-02", 1200.0)], ["weekend_session"]),
    ("Weekday bar with fractional volume", "AAPL", [bar("2025-03-03", 1200.5)], ["fractional_volume"]),
    ("Weekday bar with zero volume", "AAPL", [bar("2025-03-04", 0.0)], ["accepted"]),
    ("Weekday bar with whole-valued double", "AAPL", [bar("2025-03-05", 1200.0)], ["accepted"]),
    ("Weekend bar that fails a baseline check", "MSFT", [bar("2025-03-01", -1.0)], ["invalid_ohlcv"]),
    ("Exact duplicate", "MSFT", [bar("2025-03-03", 500.0)] * 2, ["accepted"]),
    ("Two valid versions, one with zero volume", "MSFT",
     [bar("2025-03-04", 0.0), bar("2025-03-04", 700.0)], ["conflicting_bar_key"] * 2),
    ("Fractional and whole versions of one key", "MSFT",
     [bar("2025-03-05", 700.5), bar("2025-03-05", 700.0)], ["accepted", "fractional_volume"]),
    ("Weekend bar for a ticker outside the rule", "BTC-USD", [bar("2025-03-01", 1200.0)], ["accepted"]),
]


def check_silver_rules(spark):
    payloads = {}
    for _, symbol, bars, _ in SILVER_CASES:
        payloads.setdefault(symbol, []).extend(bars)
    batch = spark.createDataFrame(
        [("yahoo", symbol, "1d", "2025-03-01", "2025-04-01", json.dumps(bars))
         for symbol, bars in payloads.items()],
        "source string, symbol string, bar_interval string, requested_from string, "
        "requested_to_exclusive string, payload string",
    )
    classified = classify_bars(parse_batch(batch))
    outcomes = {}
    for row in classified.collect():
        outcomes.setdefault((row.symbol, row.raw_date), []).append(row.reject_reason or "accepted")

    rows = []
    for case, symbol, bars, expected in SILVER_CASES:
        actual = sorted(outcomes[symbol, bars[0]["date"]])
        assert actual == expected, f"{case}: expected {expected}, got {actual}"
        rows.append((case, symbol, bars[0]["date"], ", ".join(str(b["volume"]) for b in bars),
                     ", ".join(actual)))
    silver_section = ("Silver rules", "Each input row receives at most one reason. Exact duplicates "
                      "collapse to one row.",
                      ("case", "symbol", "bar_date", "input volumes", "result per remaining row"), rows)

    accepted = accepted_bars(classified)
    warnings = count_warnings(accepted).first()
    # The conflicting zero-volume bar was rejected, so only the accepted one is a warning.
    assert (warnings.warning, warnings.bars) == ("zero_volume", 1)
    no_warnings = count_warnings(accepted.where("volume > 0")).first()
    assert (no_warnings.warning, no_warnings.bars) == ("zero_volume", 0)

    rows = []
    for label, condition in (("both accepted AAPL bars", "symbol = 'AAPL'"),
                             ("zero-volume bar removed", "symbol = 'AAPL' AND volume > 0"),
                             ("zero-volume bar alone", "symbol = 'AAPL' AND volume = 0")):
        accepted.where(condition).createOrReplaceTempView("inline_accepted_bars")
        month = spark.sql(monthly_sql("inline_accepted_bars")).collect()
        assert len(month) == 1
        rows.append((label, month[0].observed_sessions, month[0].total_volume))
    assert [row[1:] for row in rows] == [(2, 1200.0), (1, 1200.0), (1, 0.0)]
    rollup_section = ("Zero-volume bar in the monthly rollup",
                      f"Warning count for these rows: zero_volume = {warnings.bars}. The accepted "
                      "2025-03-04 bar adds one session and zero volume.",
                      ("rollup input (AAPL, 2025-03)", "observed_sessions", "total_volume"), rows)
    return [silver_section, rollup_section]


# Each series starts with 200 equal closes unless noted, so both SMAs are equal at session 200.
# Expected events are (session_number, signal_type).
CROSSOVER_CASES = [
    ("TIE", "Previous SMAs equal, then above; back to equal (no event); equal, then below; stays below",
     [100.0] * 200 + [110.0, 90.0, 90.0, 90.0, 90.0], [(201, "golden_cross"), (203, "death_cross")]),
    ("FLIP", "Strictly below to strictly above, stays above, then strictly above to strictly below",
     [100.0] * 200 + [90.0, 120.0, 120.0, 120.0, 60.0, 60.0],
     [(201, "death_cross"), (202, "golden_cross"), (206, "death_cross")]),
    ("WARMUP", "200 rising closes: SMA 50 is above SMA 200 at session 200, but there is no previous SMA 200",
     [100.0 + n for n in range(200)], []),
    ("RISING", "260 rising closes: strictly above from session 200 onward",
     [100.0 + n for n in range(260)], []),
    ("FLAT", "260 equal closes of 100.1: always equal", [100.1] * 260, []),
]


def weekdays(count):
    day, days = date(2023, 1, 2), []
    while len(days) < count:
        if day.weekday() < 5:
            days.append(day)
        day += timedelta(days=1)
    return days


def check_crossovers(spark):
    bars = [("yahoo", symbol, "1d", day, close, close, close, close, 1000.0)
            for symbol, _, closes, _ in CROSSOVER_CASES
            for day, close in zip(weekdays(len(closes)), closes)]
    smas = daily_smas(spark.createDataFrame(
        bars, "source string, symbol string, bar_interval string, bar_date date, open double, "
              "high double, low double, close double, volume double"))
    signals = {(row.symbol, row.bar_date): row.signal_type for row in find_crossovers(smas).collect()}
    sessions = {(row.symbol, row.session_number): row for row in smas.collect()}

    summary = []
    for symbol, description, closes, expected in CROSSOVER_CASES:
        actual = [(n, signals[symbol, sessions[symbol, n].bar_date]) for n in range(1, len(closes) + 1)
                  if (symbol, sessions[symbol, n].bar_date) in signals]
        assert actual == expected, f"{symbol}: expected {expected}, got {actual}"
        summary.append((symbol, description, len(closes),
                        ", ".join(f"{n}: {signal}" for n, signal in actual) or "none"))
    assert len(signals) == sum(len(case[3]) for case in CROSSOVER_CASES)
    assert sessions["RISING", 49].sma_50 is None and sessions["RISING", 50].sma_50 is not None
    assert sessions["RISING", 199].sma_200 is None and sessions["RISING", 200].sma_200 is not None

    shown = [("TIE", n) for n in range(200, 206)] + [("FLIP", n) for n in range(201, 207)]
    shown += [("WARMUP", 199), ("WARMUP", 200), ("RISING", 201), ("RISING", 202), ("FLAT", 201)]
    detail = []
    for symbol, n in shown:
        row = sessions[symbol, n]
        values = [None if value is None else float(value)
                  for value in (row.prev_sma_50, row.prev_sma_200, row.sma_50, row.sma_200)]
        detail.append((symbol, n, *values, signals.get((symbol, row.bar_date), "none")))
    return [
        ("Crossover series", "Expected and actual events match for every series.",
         ("series", "what it covers", "sessions", "events (session: signal)"), summary),
        ("Crossover values", "Previous and current SMAs around the cases above. An empty value "
         "means the window is not full.",
         ("series", "session", "prev_sma_50", "prev_sma_200", "sma_50", "sma_200", "signal"), detail),
    ]


def run_inline_checks(spark):
    return check_silver_rules(spark) + check_crossovers(spark)
