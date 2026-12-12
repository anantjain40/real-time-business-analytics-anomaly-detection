# Real-Time Business Analytics & Anomaly Detection Pipeline

**Project 15 | Business analytics · Data engineering · Operational intelligence**

An end-to-end portfolio implementation that converts synthetic retail transactions into validated event-time business KPIs, statistical exception alerts and interactive decision-support dashboards. It combines genuine Kafka transport, PySpark Structured Streaming, a local Parquet Medallion pipeline, a Databricks Delta Lake snapshot and a Windows-operated continuous demonstration.

## Business decision summary

The objective is to identify order-volume collapses, unusual successful transaction values and payment failure surges early enough for a human analyst to investigate. The application is a decision-support prototype, not a production financial system or autonomous AI decision-maker.

| Verified historical scenario KPI | Result |
|---|---:|
| Raw Kafka messages | 14,937 |
| Valid unique business transactions | 14,934 |
| Successful / failed orders | 14,097 / 837 |
| Payment failure rate | 5.60% |
| Successful transaction value | INR 76,358,547.74 |
| Failed-payment order value | INR 4,445,262.41 |
| Total attempted order value | INR 80,803,810.15 |
| Ordered quantity | 24,073 |
| Successful-order average value | INR 5,416.65 |
| Gold aggregate rows | 6,980 |
| All-scope alert records | 290 |

Financial amounts are synthetic transaction-value proxies, not audited revenue, realized loss or realized savings. Overall and regional alerts overlap; 290 alerts are not 290 independent incidents. Successful value increased by INR 2,244,117.72 versus the original source solely because of six controlled interventions. Payment surges contributed INR 318,174.66 of incremental failed-payment exposure.

**Management priorities:** investigate the missed 77.55% order-volume collapse; review payment failure and retry outcomes; prioritize North's INR 1.119 million failed-payment exposure and the Card failure rate (7.88%); strengthen Electronics monitoring (70.49% of successful value). See the [executive decision report](output/reports/executive_decision_report.md) and [evaluation methodology](docs/evaluation_methodology.md).

## Architecture

```mermaid
flowchart LR
    S[Immutable synthetic CSV] --> P[Python producer]
    F[Frozen intervention plan] --> P
    P --> K[Kafka sales-events]
    K --> B[Bronze raw Parquet]
    B --> V[Silver validation and deduplication]
    V --> G[Gold five-minute aggregates]
    G --> A[Frozen rolling detector]
    G --> X[Typed snapshot export]
    A --> H[Historical Streamlit dashboard]
    X --> D[Databricks Delta tables]
    X --> H
    K --> L[Live Spark micro-batches]
    L --> R[Atomic incremental snapshots]
    R --> U[Bounded and continuous dashboards]
    C[Windows launcher and controls] --> P
    C --> L
```

Historical and live runs are isolated by run identity. The cloud path is a bounded snapshot transfer, not a live Kafka-to-Databricks connection. See [architecture and data contracts](docs/architecture.md).

## Technology and compatibility

| Layer | Implementation |
|---|---|
| Host | Windows 11, Python 3.13.16, project virtual environment |
| Linux runtime | Ubuntu 24.04 under WSL; native Docker Engine and Compose |
| Transport | Apache Kafka 4.1.2, kafka-python 3.0.13 |
| Processing | Apache Spark 4.0.4, Scala 2.13, Java 17, Linux Python 3.10 |
| Storage | PyArrow / Parquet locally; managed Delta tables in Databricks |
| Analytics | Pandas, NumPy, deterministic statistical rules |
| Visualization | Streamlit, Plotly, Matplotlib, Jupyter |

The verified host environment contains 72 frozen installed distributions. Direct dependencies and the full lock file are retained. Preflight verified native imports, network connectivity, container/runtime versions and dependency consistency before development. No Docker Desktop or permanent PowerShell execution-policy changes are required. AWS S3 was intentionally omitted; no AWS execution is claimed.

## Data and event contract

One synthetic CSV, `data/sales_transactions.csv`, contains 15,000 order-level events from 1–5 October 2026 UTC (14 columns). The source was frozen without imputing or dropping rows. Each event contains event/order/customer/product IDs, event timestamp, product category, region, sales channel, quantity, unit price, discount, payment method, payment status and order value. The Kafka JSON envelope adds run ID, producer timestamp, schema version, replay mode and source row number. Financial calculations use integer paise to eliminate floating-point currency drift.

The historical scenario omits 66 orders and modifies 145 events through six controlled interventions. The producer adds one duplicate and two invalid test messages. Bronze retains raw bytes, keys, partition, offset, Kafka timestamp and payload digest. Silver enforces types, allowed domains and monetary rules, quarantines invalid data and deduplicates by run ID and event ID. Gold aggregates valid orders, successful/failed orders, quantity and attempted/successful/failed value by five-minute UTC window and overall or regional scope. Never sum ALL and regional rows together.

## Streaming and recovery

Kafka uses the `sales-events` topic, two partitions and replication factor one. The host endpoint is loopback port 9092; Spark uses the internal `kafka:29092` listener. Topic auto-creation is disabled. The verified Compose configuration uses persistent Kafka data and native Spark checkpoint storage. Kafka and Spark run with bounded local resource allocations. The historical pipeline deliberately stops and restarts its query using the same checkpoint; it reconciles every acknowledged message. This is verified controlled restart recovery, not arbitrary crash recovery or a high-availability guarantee.

Historical processing uses event time, five-minute windows and a two-minute watermark. Late-data behavior and controlled test records are separately validated. The live adapter finalizes windows only when their end is at or before the event-time cutoff, retaining open windows without forcing a final flush. Continuous mode holds the latest 60 finalized windows plus open windows and 100 snapshot generations; cumulative totals do not reset on expiry. At a target five events per second, synthetic event time advances 15 seconds per event. Wall-clock performance and accelerated event time remain distinct.

## Detector and evaluation

The frozen `frozen-v1` policy uses up to 20 prior eligible windows, a minimum of 10 historical observations, sample standard deviation and a directional Z-score threshold of 3.5. It also requires metric-specific relative/absolute deviation and minimum-volume gates. It scores order drops, successful-value spikes/drops and payment failure surges. Partial or unknown coverage and insufficient baselines are suppressed. Alerts have stable identities. Thresholds were selected on development dates before the held-out evaluation; the original synthetic source had previously been explored, so this is a held-out *injected scenario*, not unseen external data.

| Held-out overall-scope evaluation | Result |
|---|---:|
| Eligible observations | 1,446 |
| Suppressed observations | 282 |
| TP / FP / FN / TN | 5 / 17 / 7 / 1,417 |
| Precision | 22.73% |
| Recall | 41.67% |
| F1 | 29.41% |
| False positive rate | 1.19% |
| Incident detection | 2 of 3 |

All seven misses passed the deviation gate but failed the directional Z-score gate. The order-collapse incident was missed entirely. Non-labelled alerts may reflect naturally unusual behavior rather than genuine operational faults. Do not tune the frozen policy using these held-out results. A future detector requires a fresh development and independent evaluation cycle. The payment recovery analysis varies recovery and margin assumptions; for example, 40% recovery of incremental exposure at 25% margin implies INR 31,817.47 hypothetical contribution before intervention costs, not realized profit.

## Measured pipeline and application results

| Measurement | Verified result |
|---|---:|
| Historical producer stage 1 | 100 acknowledgements; 19.82/s |
| Historical producer stage 2 | 14,837 acknowledgements; 20.00/s |
| Kafka acknowledgement latency, median / p95 | 10.71 / 13.52 ms |
| Stage 2 Bronze backlog catch-up | 14,837 messages in 31.41 s (~472.4/s) |
| Bounded live replay | 527 messages, 178 finalized Gold rows, 11 alerts |
| Bounded snapshots observed | 20 of 22; median 4.94 s |
| Continuous live run | 447 messages, 126 finalized Gold rows, 5 alerts |
| Continuous snapshots observed | 19 of 19; median 3.68 s |
| Launcher run | 339 messages, 96 finalized Gold rows, 5 alerts |
| Saved pause/resume receipt | Paused at 218 orders for 108.27 s |

Backlog catch-up is not sustainable live throughput. Producer-to-Bronze delays include intentionally accumulated backlog and restart pauses. Dashboard delay is measured from snapshot publication to Streamlit server-side fragment observation, not browser paint. Runs have separate identities and must not be added together as one business population. Bounded retention was regression-tested on 2,500 generated events; the shorter actual demonstrations do not establish indefinite runtime durability.

## Dashboard

The historical page provides executive KPIs, trends, regional and product/channel segmentation, an alert center, pipeline quality and evaluation views. The bounded live page illustrates a reproducible historical replay. The continuous page supports Start, Pause, Resume, Stop/drain and Restart through the Windows supervisor.

![Actual continuous dashboard with increasing transaction counts](docs/images/continuous_live.png)

![Actual live successful-value spike](docs/images/value_spike.png)

![Actual stopped launcher run with restart control](docs/images/launcher_stopped.png)

Screenshots are from the verified local demonstrations, cropped to remove browser chrome. They are not mockups.

### One-click demonstration (existing configured environment)

From Windows File Explorer, use the verified desktop shortcut pointing to the project's `.venv/Scripts/python.exe` with `-u` and the absolute path to `python/dashboard_launcher.py`. Set the shortcut's working directory to the project root. The launcher starts WSL, Docker, Kafka, Streamlit and a fresh isolated Spark run, then arms the producer. Open `http://127.0.0.1:8501` if the browser does not open automatically. Click Start; pause to discuss results; resume; stop and drain; restart for a new run. Close the launcher only after the run drains. Shared Kafka remains running until explicitly stopped. The BAT wrapper is optional and was blocked by Smart App Control on the original machine; do not disable security controls or override a warning. Review trusted source before execution. See the [runbook](docs/pipeline_runbook.md) for setup, manual operation, verification and shutdown.

## Databricks and Delta Lake

Verified local export used lossless typed CSV representations and canonical SHA-256 rowset fingerprints. Databricks managed Delta tables reconciled 14,937 Bronze, 14,934 Silver and 6,980 Gold rows; every Gold aggregate was independently reproduced from Silver. A separate teaching table demonstrated MERGE, time travel, constraint rejection and independent OPTIMIZE. The executed cloud notebook has six code cells, nine saved outputs and no error outputs. The cloud evidence is a saved bounded snapshot, not continuous ingestion. See [cloud workflow](docs/databricks_workflow.md).

## Reproducibility and final QA

The final [analytical notebook](notebooks/streaming_business_analytics.ipynb) has 36 sections, 17 executed code cells, six figures, 42 outputs and zero errors. Its analysis runs from verified saved evidence without starting infrastructure. The final executive report has 2,995 words. Local integrated QA passed 36/36 checks and 39/39 regression tests, including exact raw payload/offset and cloud rowset reconciliation. Phase 4 additionally passed 26 closure checks and 25 regression tests; these overlap the final checks and must not be summed as distinct tests.

In a configured environment containing the original evidence, run:

```powershell
.\.venv\Scripts\python.exe -u python/final_integrated_qa.py
```

This is an evidence verifier for the accepted original run IDs and fingerprints, not a generic new-run validation command. Do not regenerate upstream reports or overwrite accepted notebooks in place. Reproducing a new experiment requires an isolated workspace and new evidence identities. The runbook distinguishes exact saved-evidence reproduction from new execution. Repository contents and downloadable evidence are subject to publication/privacy review; native Docker volumes and local credentials are never required public artifacts.

## Repository map

| Path | Purpose |
|---|---|
| `data/` | Frozen synthetic source |
| `python/` | Producers, validators, Spark jobs, detectors, QA and launcher |
| `pages/` and `app.py` | Streamlit application |
| `scripts/` | WSL service orchestration |
| `tests/` | Six regression suites |
| `notebooks/` | Clean local analytical notebook |
| `databricks/` | Cloud teaching workflow and executed evidence |
| `output/` | Reports, replay evidence and analytical exports (publication scope reviewed separately) |
| `lakehouse/` | Local Parquet snapshots (local runtime evidence) |
| `docs/` | Architecture, methodology and operational guides |

## Limitations and next steps

Single-broker plaintext local transport is not production security or availability certification. The default Jupyter binding is loopback; prior kernel encryption was not independently established. The statistical detector has limited held-out precision and recall, and uses synthetic data, a small incident population and an accelerated demonstration clock. Production deployment requires authentication, encryption, multi-broker recovery testing, representative real events, independent critical-volume safeguards, metric-specific evaluation, alert triage, retention controls and monitored operational SLAs. No financial recovery or commercial benefit has been observed.
