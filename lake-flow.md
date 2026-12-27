# Lake flow

`00_run_pipeline` runs Bronze, Silver, and Gold in order and stops if a stage fails.

```mermaid
flowchart TD
    yahoo["Yahoo Finance<br/>daily bars: AAPL, MSFT, NVDA"]
    bronze[("&lt;prefix&gt;_bronze<br/>raw snapshots, one per ticker")]
    yahoo -->|"01_bronze: fetch"| bronze

    subgraph silverstage["02_silver"]
        parse["Read one batch, parse bars,<br/>collapse exact duplicates"]
        base{"Baseline checks pass?"}
        weekend{"Check 1<br/>Saturday or Sunday?"}
        fraction{"Check 2<br/>Fractional volume?"}
        conflict{"More than one version<br/>of the bar key left?"}
        zero{"Check 3<br/>Volume = 0?"}
        warn["Report zero_volume count for the batch<br/>(notebook output and value returned to driver)"]
        merge["Merge on source, symbol,<br/>bar_interval, bar_date"]
        parse --> base
        base -->|yes| weekend
        weekend -->|no| fraction
        fraction -->|no| conflict
        conflict -->|no| zero
        zero -->|"no: accepted"| merge
        zero -->|"yes: accepted with warning"| merge
        zero -.->|"count, even if 0"| warn
    end

    bronze -->|"driver passes batch_id"| parse
    quarantine[("&lt;prefix&gt;_quarantine<br/>bar + reject_reason + batch_id<br/>not read by Gold")]
    base -->|"no: missing_or_unparseable_record,<br/>invalid_session_date, or invalid_ohlcv"| quarantine
    weekend -->|"yes: weekend_session"| quarantine
    fraction -->|"yes: fractional_volume"| quarantine
    conflict -->|"yes: conflicting_bar_key"| quarantine

    silver[("&lt;prefix&gt;_silver<br/>accepted daily bars")]
    merge --> silver

    subgraph goldstage["03_gold"]
        rollup["Monthly rollup<br/>sessions, prices, total volume"]
        sma["Daily sma_50 and sma_200 per series,<br/>compared with the previous session"]
    end
    silver --> rollup
    silver --> sma
    monthly[("&lt;prefix&gt;_gold_monthly")]
    crossovers[("&lt;prefix&gt;_gold_crossovers<br/>golden_cross, death_cross")]
    rollup --> monthly
    sma --> crossovers

    classDef reject fill:#fde2e1,stroke:#b3261e,color:#3b0906
    classDef warned fill:#fff1cc,stroke:#9a6b00,color:#3d2b00
    classDef table fill:#e3eefc,stroke:#2a5da8,color:#0b2447
    class quarantine reject
    class warn warned
    class bronze,silver,monthly,crossovers table
```

## Two bars traced through the flow

Both bars are **inline-check examples** from `inline_checks.py`, not Yahoo data. The inline checks run the same rules on rows in memory and don't write to the tables. The trace shows where each bar would go in the pipeline.

```mermaid
flowchart LR
    subgraph rejected["Inline check: rejected weekend bar"]
        direction LR
        a1["AAPL 2025-03-01 (Saturday)<br/>volume 1200.5"] --> a2["Baseline<br/>pass"] --> a3["Check 1: weekend<br/>reject"] --> a4[("quarantine<br/>reject_reason = weekend_session<br/>batch_id = its Bronze batch")]
    end
    subgraph accepted["Inline check: accepted zero-volume bar"]
        direction LR
        b1["AAPL 2025-03-04 (Tuesday)<br/>volume 0"] --> b2["Baseline, weekend,<br/>fractional, conflict<br/>pass"] --> b3["Check 3: zero volume<br/>warning count + 1"] --> b4[("silver")] --> b5["gold_monthly, 2025-03<br/>+1 session, +0 volume"]
        b4 --> b6["Daily SMAs<br/>its close counts as a session"]
    end
    rejected ~~~ accepted
    classDef reject fill:#fde2e1,stroke:#b3261e,color:#3b0906
    classDef warned fill:#fff1cc,stroke:#9a6b00,color:#3d2b00
    class a3,a4 reject
    class b3 warned
```

The weekend bar also has fractional volume. It gets only `weekend_session`, because the weekend check runs first and each rejected row has one reason.
