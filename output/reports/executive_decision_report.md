# Executive Business Intelligence & Decision Report

**Project 15 — Real-Time Business Analytics & Anomaly Detection Pipeline**

**Scope:** synthetic transactions, 1–5 October 2026 (UTC); full historical replay, separate live demonstrations and bounded Databricks snapshot. Monetary values are transaction-value proxies, not audited revenue or realized loss. All currency tables use INR; calculations retain integer paise until presentation.

## 1. Executive decision summary

The pipeline reconciled 14,937 acknowledged Kafka records into 14,934 unique business transactions, excluding one duplicate and quarantining two invalid messages. The Gold layer contains 6,980 nonempty overall and regional five-minute aggregates. Independent Databricks computation reproduced every aggregate with no financial discrepancy. The frozen anomaly policy generated 290 alert records across scopes and dates; overlapping scopes are not distinct incidents.

Successful transaction value was ₹76,358,547.74 with 14,097 successful payments. Failed-payment exposure was ₹4,445,262.41 across 837 payments. The most serious evaluation weakness was an injected order collapse that remained undetected. Use this application to prioritize human investigation, not to automatically block orders, modify pricing or claim financial savings.

**Management decision:** retain the verified pipeline and frozen policy as a reproducible baseline. Prioritize independent critical-volume safeguards and payment diagnostics before production adoption. The local single-broker environment is an educational demonstration, not a production resilience or capacity certification.

## 2. Business KPI reconciliation

| Metric | Original | Scenario replay | Change |
| --- | --- | --- | --- |
| valid_orders | 15,000 | 14,934 | -66 |
| successful_orders | 14,220 | 14,097 | -123 |
| failed_orders | 780 | 837 | +57 |
| ordered_quantity | 24,170 | 24,073 | -97 |
| total_order_value_paise | ₹78,251,865.66 | ₹80,803,810.15 | ₹2,551,944.49 |
| successful_value_paise | ₹74,114,430.02 | ₹76,358,547.74 | ₹2,244,117.72 |
| failed_value_paise | ₹4,137,435.64 | ₹4,445,262.41 | ₹307,826.77 |

Payment failure rate: 780/15,000 = 5.20% versus 837/14,934 = 5.60%; change +0.4047 percentage points. Successful-order AOV is ₹76,358,547.74 / 14,097 = ₹5,416.65. Overall attempted-order AOV uses all orders and total order value instead.

The exact successful-value change of ₹2,244,117.72 is attributable to the six deliberate interventions, not organic demand growth. The failed-payment change is net of the order omissions and payment conversions; the gross incremental payment exposure from the two payment surges is separately identified below.

## 3. Segment risk and concentration

### Regional

| Segment | Orders | Failures | Failure rate | Successful value | Value share | Failed value | Failure case share |
| --- | --- | --- | --- | --- | --- | --- | --- |
| North | 3686 | 231 | 6.27% | ₹20,542,233.56 | 26.90% | ₹1,119,032.82 | 27.60% |
| South | 3895 | 216 | 5.55% | ₹20,164,801.49 | 26.41% | ₹1,088,017.35 | 25.81% |
| West | 3483 | 184 | 5.28% | ₹16,943,479.61 | 22.19% | ₹883,466.39 | 21.98% |
| East | 2203 | 116 | 5.27% | ₹10,899,428.02 | 14.27% | ₹726,638.86 | 13.86% |
| Central | 1667 | 90 | 5.40% | ₹7,808,605.06 | 10.23% | ₹628,106.99 | 10.75% |

Highest rate: North (6.27%). Largest failed-payment value: North (₹1,119,032.82). Largest successful-value share: North (26.90%). Exposure rankings and failure probabilities are different prioritization measures. These descriptive differences do not establish causation; obtain gateway responses, channel availability, retry outcomes and operational logs before attributing a problem.

### Category

| Segment | Orders | Failures | Failure rate | Successful value | Value share | Failed value | Failure case share |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Electronics | 3017 | 174 | 5.77% | ₹53,824,334.10 | 70.49% | ₹3,233,516.84 | 20.79% |
| Home and Kitchen | 2920 | 150 | 5.14% | ₹11,447,363.11 | 14.99% | ₹541,198.01 | 17.92% |
| Apparel | 3773 | 212 | 5.62% | ₹7,302,132.06 | 9.56% | ₹430,499.16 | 25.33% |
| Beauty | 2222 | 129 | 5.81% | ₹2,221,538.94 | 2.91% | ₹139,883.33 | 15.41% |
| Grocery | 3002 | 172 | 5.73% | ₹1,563,179.53 | 2.05% | ₹100,165.07 | 20.55% |

Highest rate: Beauty (5.81%). Largest failed-payment value: Electronics (₹3,233,516.84). Largest successful-value share: Electronics (70.49%). Exposure rankings and failure probabilities are different prioritization measures. These descriptive differences do not establish causation; obtain gateway responses, channel availability, retry outcomes and operational logs before attributing a problem.

### Channel

| Segment | Orders | Failures | Failure rate | Successful value | Value share | Failed value | Failure case share |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Website | 6743 | 375 | 5.56% | ₹34,429,468.51 | 45.09% | ₹2,107,454.00 | 44.80% |
| Mobile App | 6683 | 388 | 5.81% | ₹34,256,633.98 | 44.86% | ₹2,018,151.82 | 46.36% |
| Physical Store | 1508 | 74 | 4.91% | ₹7,672,445.25 | 10.05% | ₹319,656.59 | 8.84% |

Highest rate: Mobile App (5.81%). Largest failed-payment value: Website (₹2,107,454.00). Largest successful-value share: Website (45.09%). Exposure rankings and failure probabilities are different prioritization measures. These descriptive differences do not establish causation; obtain gateway responses, channel availability, retry outcomes and operational logs before attributing a problem.

### Payment method

| Segment | Orders | Failures | Failure rate | Successful value | Value share | Failed value | Failure case share |
| --- | --- | --- | --- | --- | --- | --- | --- |
| UPI | 8127 | 376 | 4.63% | ₹42,144,313.40 | 55.19% | ₹1,918,487.14 | 44.92% |
| Card | 4520 | 356 | 7.88% | ₹21,629,678.39 | 28.33% | ₹1,824,046.02 | 42.53% |
| Net Banking | 1512 | 76 | 5.03% | ₹8,813,920.08 | 11.54% | ₹475,051.35 | 9.08% |
| Wallet | 775 | 29 | 3.74% | ₹3,770,635.87 | 4.94% | ₹227,677.90 | 3.46% |

Highest rate: Card (7.88%). Largest failed-payment value: UPI (₹1,918,487.14). Largest successful-value share: UPI (55.19%). Exposure rankings and failure probabilities are different prioritization measures. These descriptive differences do not establish causation; obtain gateway responses, channel availability, retry outcomes and operational logs before attributing a problem.

## 4. Six controlled incidents and financial bridge

| ID / split | UTC start | Exception | Orders before → after | Failure rate before → after | Successful value before → after | Change | Matched / labelled |
| --- | --- | --- | --- | --- | --- | --- | --- |
| D1 / development | 2026-10-02T10:00:00+00:00 | VALUE_SPIKE | 45 → 45 | 8.89% → 8.89% | ₹361,488.58 → ₹1,807,442.90 | ₹1,445,954.32 | 2/3 |
| D2 / development | 2026-10-02T14:00:00+00:00 | ORDER_DROP | 39 → 11 | 2.56% → 0.00% | ₹184,687.33 → ₹51,047.95 | ₹-133,639.38 | 1/6 |
| D3 / development | 2026-10-02T16:00:00+00:00 | PAYMENT_SURGE | 52 → 52 | 3.85% → 65.38% | ₹354,469.10 → ₹115,780.85 | ₹-238,688.25 | 3/3 |
| H1 / heldout | 2026-10-04T10:00:00+00:00 | VALUE_SPIKE | 50 → 50 | 8.00% → 8.00% | ₹474,357.98 → ₹1,897,431.92 | ₹1,423,073.94 | 2/3 |
| H2 / heldout | 2026-10-05T14:00:00+00:00 | ORDER_DROP | 49 → 11 | 2.04% → 9.09% | ₹215,909.29 → ₹42,812.79 | ₹-173,096.50 | 0/6 |
| H3 / heldout | 2026-10-05T16:00:00+00:00 | PAYMENT_SURGE | 44 → 44 | 6.82% → 65.91% | ₹133,880.86 → ₹54,394.45 | ₹-79,486.41 | 3/3 |

| Intervention | Successful value change | Failed value change | Total value change |
| --- | --- | --- | --- |
| VALUE_SPIKE | ₹2,869,028.26 | ₹0.00 | ₹2,869,028.26 |
| ORDER_DROP | ₹-306,735.88 | ₹-10,347.89 | ₹-317,083.77 |
| PAYMENT_SURGE | ₹-318,174.66 | ₹318,174.66 | ₹0.00 |

H2 removed 38 of 49 orders (77.55%), with ₹173,096.50 less successful value. No target observation alerted. H3 converted 26 payments and increased failed-payment exposure by ₹79,486.41; all three target windows were detected. Value spikes deliberately scale monetary fields while preserving arithmetic. Real-world analogues could include pricing errors or unusual purchases, but no actual causes are established by synthetic labels.

## 5. Anomaly evaluation and missed-observation diagnosis

The chronological design uses 1 October as warm-up, 2–3 October for development and 4–5 October for held-out injected incidents. Five configurations were compared on development F1; policy `frozen-v1` uses 20 prior eligible observations, at least 10 historical observations and a directional Z threshold of 3.5. Current observations are excluded from their own baseline. Incomplete coverage and insufficient payment volumes suppress scoring. The underlying historical source was previously explored, so this is not an external unseen dataset.

The held-out evaluation covers only organization-wide labelled target metrics. Of 1,728 observations, 1,446 were eligible and 282 suppressed; 12 labelled positives were all eligible. Naturally unusual unlabelled observations count as false positives under the synthetic label definition.

| Measure | Calculation | Result |
| --- | --- | --- |
| Precision | 5/(5+17) | 22.73% |
| Recall | 5/(5+7) | 41.67% |
| F1 | 10/(10+17+7) | 29.41% |
| False positive rate | 17/(17+1417) | 1.19% |
| Incident detection | 2/3 | 66.67% |

| Development history | Z | TP | FP | FN | F1 |
| --- | --- | --- | --- | --- | --- |
| 12 | 2.5 | 7 | 38 | 5 | 24.56% |
| 12 | 3.0 | 6 | 23 | 6 | 29.27% |
| 20 | 2.5 | 6 | 31 | 6 | 24.49% |
| 20 | 3.0 | 6 | 21 | 6 | 30.77% |
| 20 | 3.5 | 6 | 13 | 6 | 38.71% |

| Missed incident | Window start UTC | Metric | Current | Baseline | Deviation | Z | Failed gate |
| --- | --- | --- | --- | --- | --- | --- | --- |
| H1 | 2026-10-04T10:05:00+00:00 | successful_value_paise | 2.578e+07 | 9.189e+06 | 180.56% | 1.4334 | DIRECTIONAL_Z_SCORE |
| H2 | 2026-10-05T14:00:00+00:00 | valid_orders | 5 | 16.9 | -70.41% | -2.8306 | DIRECTIONAL_Z_SCORE |
| H2 | 2026-10-05T14:00:00+00:00 | successful_value_paise | 1.847e+06 | 8.69e+06 | -78.74% | -1.0907 | DIRECTIONAL_Z_SCORE |
| H2 | 2026-10-05T14:05:00+00:00 | valid_orders | 3 | 16.2 | -81.48% | -2.6734 | DIRECTIONAL_Z_SCORE |
| H2 | 2026-10-05T14:05:00+00:00 | successful_value_paise | 2.265e+06 | 8.291e+06 | -72.68% | -0.9344 | DIRECTIONAL_Z_SCORE |
| H2 | 2026-10-05T14:10:00+00:00 | valid_orders | 3 | 15.7 | -80.89% | -2.2193 | DIRECTIONAL_Z_SCORE |
| H2 | 2026-10-05T14:10:00+00:00 | successful_value_paise | 1.69e+05 | 8.302e+06 | -97.96% | -1.2635 | DIRECTIONAL_Z_SCORE |

Monetary score values above are in paise; other score units are orders or percentage points as appropriate. All seven missed targets passed the percentage-deviation condition but failed the directional Z-score requirement. The 17 non-labelled alerts comprise successful_value_paise: 10, payment_failure_rate_pct: 7. Do not lower thresholds against held-out labels; develop a new policy and test independently. H1 and H3 were first detected at a window end five historical minutes after incident onset, not five wall-clock minutes after ingestion.

| Payment-only comparison | Eligible population | Precision | Recall | F1 | FPR |
| --- | --- | --- | --- | --- | --- |
| Static 20% | 296 | 27.27% | 100.00% | 42.86% | 2.73% |
| Rolling policy | 296 | 30.00% | 100.00% | 46.15% | 2.39% |

## 6. Alert distribution and investigation workload

| Scope | Alert records |
| --- | --- |
| North | 54 |
| ALL | 53 |
| West | 50 |
| South | 47 |
| Central | 45 |
| East | 41 |

| Severity | Alert records |
| --- | --- |
| CRITICAL | 231 |
| WARNING | 59 |

| Metric | Alert records |
| --- | --- |
| successful_value_paise | 267 |
| payment_failure_rate_pct | 21 |
| valid_orders | 2 |

| Assumed minutes per alert | Total review hours | Non-labelled review hours |
| --- | --- | --- |
| 5 | 1.83 | 1.42 |
| 10 | 3.67 | 2.83 |
| 15 | 5.50 | 4.25 |

Review workload is hypothetical; unlabelled alerts can still warrant investigation. Deduplicated alert identities are not the same as deduplicated real-world incidents. Correlate adjacent windows and regional/overall alerts before opening tickets.

## 7. Financial sensitivity (not forecast)

Gross synthetic payment intervention exposure: ₹318,174.66; held-out payment intervention exposure: ₹79,486.41. Recovered value = exposure × assumed recovery rate; hypothetical contribution = recovered value × assumed margin. Costs and retry success are not observed.

| Recovery % | Margin % | Potential recovered INR | Hypothetical contribution INR |
| --- | --- | --- | --- |
| 10 | 15 | 31817.47 | 4772.62 |
| 10 | 25 | 31817.47 | 7954.37 |
| 10 | 35 | 31817.47 | 11136.11 |
| 25 | 15 | 79543.67 | 11931.55 |
| 25 | 25 | 79543.67 | 19885.92 |
| 25 | 35 | 79543.67 | 27840.28 |
| 40 | 15 | 127269.86 | 19090.48 |
| 40 | 25 | 127269.86 | 31817.47 |
| 40 | 35 | 127269.86 | 44544.45 |
| 50 | 15 | 159087.33 | 23863.10 |
| 50 | 25 | 159087.33 | 39771.83 |
| 50 | 35 | 159087.33 | 55680.57 |

## 8. Engineering performance and cloud evidence

| Measured component | Result |
| --- | --- |
| Kafka ack median | 10.71 ms |
| Kafka ack p95 | 13.52 ms |
| Kafka ack maximum | 739.34 ms |
| Stage 2 publication rate | 19.999 events/s |
| Stage 2 Bronze catch-up | 472.42 events/s |
| Silver validation | 19.74 s |
| Silver deduplication | 5.73 s |
| Gold stages | 10.92 s |
| Anomaly scoring | 1.67 s |

Kafka preserves raw events; Bronze records offsets and raw bytes; Silver validates and deduplicates; Gold uses event-time windows and a two-minute watermark. A controlled graceful query stop/restart recovered the original checkpoint and all acknowledged records. This is not arbitrary crash recovery. Catch-up throughput is a backlog measurement; producer-to-Bronze delays include deliberate backlog and restart pauses. Databricks managed Delta tables reproduced all 6,980 Gold aggregates from transferred Silver records; MERGE, time travel, constraint rejection and independent OPTIMIZE were demonstrated in a separate teaching table. AWS S3 was omitted.

| Separate demonstration | Transactions | Finalized Gold | Alerts | Generations observed |
| --- | --- | --- | --- | --- |
| Bounded | 527 | 178 | 11 | 20/22 |
| Continuous | 447 | 126 | 5 | 19/19 |
| Launcher | 339 | 96 | 5 | 15/15 |

Bounded live snapshot-to-fragment: minimum 0.10 s, median 4.94 s, maximum 5.21 s.

Continuous snapshot-to-fragment: minimum 1.27 s, median 3.68 s, maximum 3.83 s.

Bounded alert delivery median: 4.99 s. Launcher pause/resume receipts: 218 orders, 108.27 seconds, RESUME. Continuous state retention was additionally tested at 2,500 synthetic events; the shorter actual runs do not independently establish long-duration retention behavior. Measurements are server-side fragment observations, not browser paint. The continuous clock is accelerated; incomplete final windows are not forced closed. Distinct run IDs do not alone establish a repeated restart action.

## 9. Ranked management action plan

| Priority | Evidence and risk | Action | Proposed owner | Proposed success criterion |
| --- | --- | --- | --- | --- |
| P1 | Missed H2 volume collapse; 7 missed observations | Check pipeline freshness, source completeness and application availability; validate an independent critical-volume rule on new cases | Operations + Analytics | ≥90% incident detection on expanded independent test |
| P1 | ₹318,174.66 synthetic additional payment exposure | Obtain gateway logs and retry outcomes; rank payment methods by rate and value | Payments | Track confirmed recovery and failure reasons; set targets after baseline |
| P1 | One duplicate, two invalid messages | Retain raw bytes, enforce schema, reconcile offsets and investigate quarantine | Data Engineering | Zero unexplained count or financial discrepancies |
| P2 | Concentrated regional and category exposure | Investigate high-rate and high-value segments separately; reconcile to channel logs | Regional and Category Operations | Segment exception ownership and verified case closure |
| P2 | 22.73% precision; 17 non-labelled alerts | Test metric-specific thresholds and alert correlation on independent development data | Analytics | ≥60% precision and ≥80% recall on new test |
| P3 | Measured continuous median observation delay | Monitor freshness, backlog and checkpoint recovery; establish service-level objectives | Data Engineering | Median server-side observation ≤5 s under stated test conditions |

Proposed targets are planning objectives, not achieved results. Start by verifying data completeness and payment state before escalating an anomaly. Record incident IDs, scope, timestamps, relevant logs, analyst disposition and actual outcomes; track investigation time, recurrence and remediation efficacy. Business owners should review these indicators alongside source-system availability, rather than interpreting synthetic transaction changes as revenue or customer behavior.

## 10. Limitations and production-readiness gates

The single-broker local demonstration has no high-availability certification. Production requires representative events, stronger delivery and crash-recovery testing, retention and access policies, authentication, infrastructure monitoring, incident escalation and a larger independent labelled evaluation. The cloud component is a bounded snapshot transfer, not a live Kafka connection. The frozen detector has low recall and precision; no autonomous business decisions are recommended. Financial recovery and analyst-cost scenarios are hypothetical. The dashboard distinguishes historical event time, accelerated synthetic time and wall-clock measurement. No new dependencies or paid cloud services were introduced in Phase 4.

## 11. Evidence and reproducibility

Phase 3 closure: 27/27. Phase 4 closure: 26/26; 25 regression tests. Canonical evidence: `output/phase3_completion_report.json`, `output/phase4_completion_report.json`, `output/business_impact/business_impact_report.json`, `output/evaluation/heldout_anomaly_evaluation.json`, `output/evaluation/anomaly_policy_freeze.json` and the Phase 3 monitoring snapshot. Source, policy and upstream artifact fingerprints are validated before report generation. Final notebook execution, repository privacy inspection and GitHub publication are separate Phase 5 tasks, not claimed as completed here.
