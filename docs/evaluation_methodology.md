# Anomaly evaluation methodology

[Return to README](../README.md)

## Chronological experiment

October 1 UTC provides warmup, October 2–3 development, and October 4–5 held-out scenario evaluation. The six controlled interventions are successful-value spikes, order drops and payment failure surges, with three incidents per split. Labels describe target metric/window observations, not every possible natural anomaly. The original source was previously explored; the holdout is a controlled scenario, not an unseen external business dataset.

The policy scores each scope and metric from prior eligible observations only. The rolling mean and sample standard deviation exclude the current window. The directional Z-score is `(current - mean) / sample_std`; percentage deviation is `100 * (current - mean) / mean` where the mean permits it. Ineligible coverage and insufficient history suppress scoring. Zero-variance handling uses the explicitly implemented fallback rather than division by zero. Payment rules additionally use minimum current volume, minimum failures and percentage-point deviation. The frozen policy is stored in `output/evaluation/anomaly_policy_freeze.json`.

| Development history | Z threshold | TP | FP | FN | F1 |
|---:|---:|---:|---:|---:|---:|
| 12 | 2.5 | 7 | 38 | 5 | 24.56% |
| 12 | 3.0 | 6 | 23 | 6 | 29.27% |
| 20 | 2.5 | 6 | 31 | 6 | 24.49% |
| 20 | 3.0 | 6 | 21 | 6 | 30.77% |
| 20 | 3.5 | 6 | 13 | 6 | 38.71% |

The selected 20/3.5 configuration maximized development F1 among these five candidates. It is not tuned on held-out data. Held-out eligible population 1,446: TP 5, FP 17, FN 7, TN 1,417. Precision = 5/22; recall = 5/12; F1 = 10/34; FPR = 17/1434. Incident coverage = 2/3. Suppressed 282 observations are excluded from the eligible confusion matrix. Held-out H1 value spike detected 2/3, H2 order collapse 0/6, H3 payment surge 3/3. All seven misses failed directional Z-score despite passing deviation gates. Fifteen-minute H2 order count decreased from 49 to 11, while successful value decreased INR 173,096.50. Non-labelled alerts are not necessarily invalid commercial signals.

Review `output/business_impact/missed_observations.csv`, `incident_impacts.csv`, `nonlabel_alerts.csv` and `recovery_scenarios.csv` under the same folder. The financial scenarios use assumed recovery and contribution margins; costs and realized recovery were not observed. Future improvements should be tested on fresh data, not presented as achieved gains.
