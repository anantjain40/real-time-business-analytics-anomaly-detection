# Business Requirements Document — Project 15
**Status:** Initial baseline | **Business:** Fictional Indian omnichannel retailer

**Problem:** Periodic reports delay recognition of order-volume deterioration, payment failures and unusual transaction values.

**Objective:** Deliver a continuously refreshed operational view from genuinely streamed, simulated transactions, with traceable statistical alerts and reliable analytical storage.

**Stakeholders:** Operations (incident triage), Sales (segment performance), Finance (successful transaction value), Payment Operations (failure investigation), Data Engineering (reliability), BI (definitions and reporting), IT (availability).

**Functional requirements:** Replay one reproducible sales CSV to a Kafka topic; preserve original event time and replay metadata; parse explicit schemas; persist raw events; quarantine invalid records; handle business duplicates; compute event-time windows; publish finalized KPI records and stable alerts. Display order count, successful transaction value (not recognized accounting revenue), successful AOV, payment failure rate, region/category results, data quality, lag and freshness. Separate provisional from finalized results. Evaluate alerts against a separate injection manifest, not detector inputs. Demonstrate checkpoint recovery and reconcile source, replay, storage and dashboard totals. Export a bounded snapshot for Databricks Delta Bronze/Silver/Gold where free access is verified.

**Nonfunctional requirements:** Single broker and local Spark runtime; approximately 8 GB host RAM; bounded state and reads; explicit UTC timestamps and integer paise/decimal financial calculations; no paid services or credentials in Git; dependency freeze before business development.

**Acceptance criteria:** Successful Kafka-to-Spark functional smoke test; independently reconciled counts and currency totals; verified restart with no unexplained loss/duplication; documented late-event handling; reproducible anomaly evaluation (precision, recall and latency, no fabricated targets); functioning dashboard with measured freshness; cleaned rerunnable notebook, executive report, QA evidence and verified GitHub publication. Databricks completion and AWS omission recorded separately.

**Assumptions/limitations:** One row per order and initial payment outcome; synthetic source, no real commercial system; no cancellation/refund KPI; one broker is not highly available; anomalies are signals, not confirmed incidents; cloud access and runtime performance require verification.
