"""Generate a read-only executive report from verified Phase 3/4 artifacts."""
import hashlib
import math
import json
from collections import Counter
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'output'
METRICS = ('valid_orders','successful_orders','failed_orders','ordered_quantity',
           'total_order_value_paise','successful_value_paise','failed_value_paise')


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_text(encoding='utf-8-sig'))


def need(condition, message):
    if not condition:
        raise ValueError(message)


def verify_hashes(root, hashes):
    need(bool(hashes), 'Empty evidence manifest')
    for name, expected in hashes.items():
        path = (root / name).resolve()
        need(path.is_relative_to(root.resolve()), 'Evidence path outside project')
        need(path.is_file() and sha(path) == expected, f'Evidence changed or missing: {name}')


def money(paise):
    return f'₹{Decimal(paise)/100:,.2f}'


def pct(x):
    return f'{100*x:.2f}%'


def rate(n, d):
    return n / d if d else 0


def table(headers, rows):
    return '\n'.join(['| '+' | '.join(headers)+' |', '| '+' | '.join(['---']*len(headers))+' |', *['| '+' | '.join(str(v) for v in row)+' |' for row in rows]])


def validate(p3, p4, b, ev, freeze, snapshot):
    need(all(r['overall_status']=='PASS' for r in (p3,p4,b,ev,freeze,snapshot)), 'Unverified input')
    need((p3['checks_passed'],p4['checks_passed'],p4['regression_tests'])==(27,26,25) and p3['checks_failed']==p4['checks_failed']==0, 'Closure counts mismatch')
    need(p3['run_id']==p4['run_id']==b['run_id']==snapshot['run_id'], 'Run identity mismatch')
    need(p3['business_metrics']==p4['business_metrics']==b['replay']==ev['reference_kpis'], 'KPI mismatch')
    need(p3['heldout_metrics']==p4['heldout_metrics']==b['heldout']==ev['metrics'], 'Evaluation mismatch')
    need(p3['policy_sha256']==p4['policy_sha256']==b['policy_sha256']==ev['policy_freeze_sha256'], 'Policy mismatch')
    need(snapshot['policy']==freeze['policy']==ev['policy'], 'Policy contents mismatch')
    need((p3['bronze_rows'],p3['silver_rows'],p3['duplicate_rows'],p3['invalid_rows'],p3['gold_rows'])==(14937,14934,1,2,6980), 'Layer totals mismatch')
    need(len(snapshot['alerts'])==p3['all_scope_alerts']==290 and len(snapshot['scores'])==25920 and len({a['alert_id'] for a in snapshot['alerts']})==290, 'Alert counts mismatch')
    for k in METRICS:
        need(sum(r['delta'][k] for r in b['incidents'])==b['delta'][k]==b['replay'][k]-b['baseline'][k], f'Financial bridge mismatch: {k}')
    need(len(b['incidents'])==6 and len(b['misses'])==7 and len(b['false_alerts'])==17, 'Investigation cardinality mismatch')
    need(b['misses_by_gate']=={'DIRECTIONAL_Z_SCORE':7} and b['incremental_payment_exposure_paise']==31817466, 'Investigation results mismatch')
    for dim, n in [('region',5),('product_category',5),('sales_channel',3),('payment_method',4)]:
        rows=[r for r in b['segments'] if r['dimension']==dim]
        need(len(rows)==n and len({r['segment'] for r in rows})==n, 'Segment cardinality mismatch: '+dim)
        need(all(sum(r[k] for r in rows)==b['replay'][k] for k in METRICS), 'Segment reconciliation mismatch: '+dim)
    for key, n, g, a in [('bounded_live',527,178,11),('continuous_live',447,126,5),('launcher_run',339,96,5)]:
        r=p4[key];need((r['received'],r['finalized_gold_rows'],r['alerts'])==(n,g,a), 'Live evidence mismatch: '+key)
    need(any(x['orders']==218 and x['reason']=='RESUME' and x['seconds']>0 for x in p4['launcher_run']['pause_receipts']), 'Missing launcher pause evidence')
    need(p4['aws_s3'].startswith('OMITTED'), 'Cloud scope mismatch')


def latency_triplet(record, source):
    """Read the exact persisted latency schema for each verified run."""
    schemas = {
        'bounded_live': ('min_seconds', 'median_seconds', 'max_seconds'),
        'continuous_live': ('min', 'median', 'max'),
    }
    need(source in schemas, f'Unknown latency source: {source}')
    keys = schemas[source]
    need(isinstance(record, dict) and all(k in record for k in keys),
         f'Missing latency fields for {source}: expected {keys}')
    values = tuple(record[k] for k in keys)
    need(all(type(v) in (int, float) and math.isfinite(v) for v in values),
         f'Invalid latency values for {source}: {values}')
    need(0 <= values[0] <= values[1] <= values[2],
         f'Invalid latency ordering for {source}: {values}')
    return values


def render(p3,p4,b,ev,freeze,snapshot):
    validate(p3,p4,b,ev,freeze,snapshot)
    a,r,d=b['baseline'],b['replay'],b['delta']; h=b['heldout']; f=freeze['policy']; perf=p3['performance']
    parts=[]
    def add(s): parts.append(s.strip())
    add('''# Executive Business Intelligence & Decision Report

**Project 15 — Real-Time Business Analytics & Anomaly Detection Pipeline**

**Scope:** synthetic transactions, 1–5 October 2026 (UTC); full historical replay, separate live demonstrations and bounded Databricks snapshot. Monetary values are transaction-value proxies, not audited revenue or realized loss. All currency tables use INR; calculations retain integer paise until presentation.

## 1. Executive decision summary''')
    add(f'''The pipeline reconciled {p3['bronze_rows']:,} acknowledged Kafka records into {r['valid_orders']:,} unique business transactions, excluding one duplicate and quarantining two invalid messages. The Gold layer contains {p3['gold_rows']:,} nonempty overall and regional five-minute aggregates. Independent Databricks computation reproduced every aggregate with no financial discrepancy. The frozen anomaly policy generated {p3['all_scope_alerts']} alert records across scopes and dates; overlapping scopes are not distinct incidents.

Successful transaction value was {money(r['successful_value_paise'])} with {r['successful_orders']:,} successful payments. Failed-payment exposure was {money(r['failed_value_paise'])} across {r['failed_orders']:,} payments. The most serious evaluation weakness was an injected order collapse that remained undetected. Use this application to prioritize human investigation, not to automatically block orders, modify pricing or claim financial savings.

**Management decision:** retain the verified pipeline and frozen policy as a reproducible baseline. Prioritize independent critical-volume safeguards and payment diagnostics before production adoption. The local single-broker environment is an educational demonstration, not a production resilience or capacity certification.''')
    add('## 2. Business KPI reconciliation')
    add(table(['Metric','Original','Scenario replay','Change'],[(k, money(a[k]) if k.endswith('_paise') else f'{a[k]:,}',money(r[k]) if k.endswith('_paise') else f'{r[k]:,}',money(d[k]) if k.endswith('_paise') else f'{d[k]:+,}') for k in METRICS]))
    add(f'''Payment failure rate: {a['failed_orders']:,}/{a['valid_orders']:,} = {pct(rate(a['failed_orders'],a['valid_orders']))} versus {r['failed_orders']:,}/{r['valid_orders']:,} = {pct(rate(r['failed_orders'],r['valid_orders']))}; change {(rate(r['failed_orders'],r['valid_orders'])-rate(a['failed_orders'],a['valid_orders']))*100:+.4f} percentage points. Successful-order AOV is {money(r['successful_value_paise'])} / {r['successful_orders']:,} = {money(Decimal(r['successful_value_paise'])/r['successful_orders'])}. Overall attempted-order AOV uses all orders and total order value instead.

The exact successful-value change of {money(d['successful_value_paise'])} is attributable to the six deliberate interventions, not organic demand growth. The failed-payment change is net of the order omissions and payment conversions; the gross incremental payment exposure from the two payment surges is separately identified below.''')
    add('## 3. Segment risk and concentration')
    for dim, label in [('region','Regional'),('product_category','Category'),('sales_channel','Channel'),('payment_method','Payment method')]:
        rows=sorted((v for v in b['segments'] if v['dimension']==dim),key=lambda v:-v['failed_value_paise'])
        add('### '+label)
        add(table(['Segment','Orders','Failures','Failure rate','Successful value','Value share','Failed value','Failure case share'],[(v['segment'],v['valid_orders'],v['failed_orders'],f"{v['failure_rate_pct']:.2f}%",money(v['successful_value_paise']),f"{v['successful_value_share_pct']:.2f}%",money(v['failed_value_paise']),f"{v['failed_order_share_pct']:.2f}%") for v in rows]))
        high=max(rows,key=lambda v:v['failure_rate_pct']); top=rows[0]; concentrated=max(rows,key=lambda v:v['successful_value_paise'])
        add(f"Highest rate: {high['segment']} ({high['failure_rate_pct']:.2f}%). Largest failed-payment value: {top['segment']} ({money(top['failed_value_paise'])}). Largest successful-value share: {concentrated['segment']} ({concentrated['successful_value_share_pct']:.2f}%). Exposure rankings and failure probabilities are different prioritization measures. These descriptive differences do not establish causation; obtain gateway responses, channel availability, retry outcomes and operational logs before attributing a problem.")
    add('## 4. Six controlled incidents and financial bridge')
    add(table(['ID / split','UTC start','Exception','Orders before → after','Failure rate before → after','Successful value before → after','Change','Matched / labelled'],[(v['id']+' / '+v['split'],v['start_utc'],v['kind'],f"{v['before']['valid_orders']} → {v['after']['valid_orders']}",f"{v['before_failure_pct']:.2f}% → {v['after_failure_pct']:.2f}%",money(v['before']['successful_value_paise'])+' → '+money(v['after']['successful_value_paise']),money(v['delta']['successful_value_paise']),f"{v['detection']['matched_windows']}/{v['detection']['target_windows']}") for v in b['incidents']]))
    add(table(['Intervention','Successful value change','Failed value change','Total value change'],[(x['kind'],*[money(x['delta'][k]) for k in ('successful_value_paise','failed_value_paise','total_order_value_paise')]) for x in b['kind_bridge']]))
    h2=next(v for v in b['incidents'] if v['id']=='H2');h3=next(v for v in b['incidents'] if v['id']=='H3')
    add(f'''H2 removed {h2['before']['valid_orders']-h2['after']['valid_orders']} of {h2['before']['valid_orders']} orders ({pct(-h2['delta']['valid_orders']/h2['before']['valid_orders'])}), with {money(-h2['delta']['successful_value_paise'])} less successful value. No target observation alerted. H3 converted {h3['delta']['failed_orders']} payments and increased failed-payment exposure by {money(h3['delta']['failed_value_paise'])}; all three target windows were detected. Value spikes deliberately scale monetary fields while preserving arithmetic. Real-world analogues could include pricing errors or unusual purchases, but no actual causes are established by synthetic labels.''')
    add('## 5. Anomaly evaluation and missed-observation diagnosis')
    add(f'''The chronological design uses 1 October as warm-up, 2–3 October for development and 4–5 October for held-out injected incidents. Five configurations were compared on development F1; policy `{f['version']}` uses {f['history']} prior eligible observations, at least {f['min_history']} historical observations and a directional Z threshold of {f['z_threshold']}. Current observations are excluded from their own baseline. Incomplete coverage and insufficient payment volumes suppress scoring. The underlying historical source was previously explored, so this is not an external unseen dataset.

The held-out evaluation covers only organization-wide labelled target metrics. Of {h['population']:,} observations, {h['eligible']:,} were eligible and {h['suppressed']:,} suppressed; {h['labelled']} labelled positives were all eligible. Naturally unusual unlabelled observations count as false positives under the synthetic label definition.''')
    add(table(['Measure','Calculation','Result'],[('Precision',f"{h['tp']}/({h['tp']}+{h['fp']})",pct(h['precision'])),('Recall',f"{h['tp']}/({h['tp']}+{h['fn_all']})",pct(h['recall_all'])),('F1',f"{2*h['tp']}/({2*h['tp']}+{h['fp']}+{h['fn_all']})",pct(h['f1_all'])),('False positive rate',f"{h['fp']}/({h['fp']}+{h['tn']})",pct(h['fpr_eligible'])),('Incident detection','2/3',pct(h['incident_detection_rate']))]))
    add(table(['Development history','Z','TP','FP','FN','F1'],[(c['policy']['history'],c['policy']['z_threshold'],c['metrics']['tp'],c['metrics']['fp'],c['metrics']['fn_all'],pct(c['metrics']['f1_all'])) for c in freeze['candidates']]))
    add(table(['Missed incident','Window start UTC','Metric','Current','Baseline','Deviation','Z','Failed gate'],[(v['incident_id'],v['window_start'],v['metric_name'],f"{v['current_value']:.4g}",f"{v['baseline_value']:.4g}",f"{v['deviation_pct']:.2f}%",f"{v['anomaly_score']:.4f}",', '.join(v['failed_gates'])) for v in b['misses']]))
    add('Monetary score values above are in paise; other score units are orders or percentage points as appropriate. All seven missed targets passed the percentage-deviation condition but failed the directional Z-score requirement. The 17 non-labelled alerts comprise '+', '.join(f'{k}: {v}' for k,v in b['false_alerts_by_metric'].items())+'. Do not lower thresholds against held-out labels; develop a new policy and test independently. H1 and H3 were first detected at a window end five historical minutes after incident onset, not five wall-clock minutes after ingestion.')
    compare=ev['payment_baseline'];add(table(['Payment-only comparison','Eligible population','Precision','Recall','F1','FPR'],[(name,compare['population'],pct(compare[k]['precision']),pct(compare[k]['recall']),pct(compare[k]['f1']),pct(compare[k]['fpr'])) for k,name in [('static_20_percent','Static 20%'),('rolling','Rolling policy')]]))
    add('## 6. Alert distribution and investigation workload')
    byscope=Counter(a['business_scope'] for a in snapshot['alerts']);bysev=Counter(a['severity'] for a in snapshot['alerts']);bymetric=Counter(a['metric_name'] for a in snapshot['alerts'])
    for label,c in [('Scope',byscope),('Severity',bysev),('Metric',bymetric)]:add(table([label,'Alert records'],c.most_common()))
    add(table(['Assumed minutes per alert','Total review hours','Non-labelled review hours'],[(v['minutes_per_alert'],f"{v['all_review_hours']:.2f}",f"{v['nonlabel_review_hours']:.2f}") for v in b['review_workload']]))
    add('Review workload is hypothetical; unlabelled alerts can still warrant investigation. Deduplicated alert identities are not the same as deduplicated real-world incidents. Correlate adjacent windows and regional/overall alerts before opening tickets.')
    add('## 7. Financial sensitivity (not forecast)')
    add(f"Gross synthetic payment intervention exposure: {money(b['incremental_payment_exposure_paise'])}; held-out payment intervention exposure: {money(b['heldout_payment_exposure_paise'])}. Recovered value = exposure × assumed recovery rate; hypothetical contribution = recovered value × assumed margin. Costs and retry success are not observed.")
    add(table(['Recovery %','Margin %','Potential recovered INR','Hypothetical contribution INR'],[(x['recovery_pct'],x['assumed_contribution_margin_pct'],x['recovered_value_inr'],x['hypothetical_contribution_inr']) for x in b['recovery_scenarios']]))
    add('## 8. Engineering performance and cloud evidence')
    add(table(['Measured component','Result'],[('Kafka ack median',f"{perf['ack_latency_ms']['median']:.2f} ms"),('Kafka ack p95',f"{perf['ack_latency_ms']['p95_nearest_rank']:.2f} ms"),('Kafka ack maximum',f"{perf['ack_latency_ms']['maximum']:.2f} ms"),('Stage 2 publication rate',f"{perf['publisher_sessions'][1]['effective_ack_rate']:.3f} events/s"),('Stage 2 Bronze catch-up',f"{perf['bronze_sessions'][1]['input_rows']/perf['bronze_sessions'][1]['elapsed_seconds']:.2f} events/s"),('Silver validation',f"{perf['silver_validation_seconds']:.2f} s"),('Silver deduplication',f"{perf['silver_dedup_seconds']:.2f} s"),('Gold stages',f"{sum(perf['gold_stage_seconds']):.2f} s"),('Anomaly scoring',f"{perf['actual_gold_scoring_seconds']:.2f} s")]))
    add('Kafka preserves raw events; Bronze records offsets and raw bytes; Silver validates and deduplicates; Gold uses event-time windows and a two-minute watermark. A controlled graceful query stop/restart recovered the original checkpoint and all acknowledged records. This is not arbitrary crash recovery. Catch-up throughput is a backlog measurement; producer-to-Bronze delays include deliberate backlog and restart pauses. Databricks managed Delta tables reproduced all 6,980 Gold aggregates from transferred Silver records; MERGE, time travel, constraint rejection and independent OPTIMIZE were demonstrated in a separate teaching table. AWS S3 was omitted.')
    add(table(['Separate demonstration','Transactions','Finalized Gold','Alerts','Generations observed'],[(name,x['received'],x['finalized_gold_rows'],x['alerts'],f"{x['observed_generations']}/{x['generations']}") for name,x in [('Bounded',p4['bounded_live']),('Continuous',p4['continuous_live']),('Launcher',p4['launcher_run'])]]))
    for label,key in [('Bounded live snapshot-to-fragment','bounded_live'),('Continuous snapshot-to-fragment','continuous_live')]:
        lo, mid, hi = latency_triplet(p4[key]['snapshot_to_fragment_seconds'], key)
        add(f"{label}: minimum {lo:.2f} s, median {mid:.2f} s, maximum {hi:.2f} s.")
    z=p4['bounded_live']['alert_creation_to_fragment_seconds'];add(f"Bounded alert delivery median: {z['median_seconds']:.2f} s. Launcher pause/resume receipts: "+'; '.join(f"{x['orders']} orders, {x['seconds']:.2f} seconds, {x['reason']}" for x in p4['launcher_run']['pause_receipts'])+'. Continuous state retention was additionally tested at 2,500 synthetic events; the shorter actual runs do not independently establish long-duration retention behavior. Measurements are server-side fragment observations, not browser paint. The continuous clock is accelerated; incomplete final windows are not forced closed. Distinct run IDs do not alone establish a repeated restart action.')
    add('## 9. Ranked management action plan')
    add(table(['Priority','Evidence and risk','Action','Proposed owner','Proposed success criterion'],[('P1','Missed H2 volume collapse; 7 missed observations','Check pipeline freshness, source completeness and application availability; validate an independent critical-volume rule on new cases','Operations + Analytics','≥90% incident detection on expanded independent test'),('P1',money(b['incremental_payment_exposure_paise'])+' synthetic additional payment exposure','Obtain gateway logs and retry outcomes; rank payment methods by rate and value','Payments','Track confirmed recovery and failure reasons; set targets after baseline'),('P1','One duplicate, two invalid messages','Retain raw bytes, enforce schema, reconcile offsets and investigate quarantine','Data Engineering','Zero unexplained count or financial discrepancies'),('P2','Concentrated regional and category exposure','Investigate high-rate and high-value segments separately; reconcile to channel logs','Regional and Category Operations','Segment exception ownership and verified case closure'),('P2',pct(h['precision'])+' precision; 17 non-labelled alerts','Test metric-specific thresholds and alert correlation on independent development data','Analytics','≥60% precision and ≥80% recall on new test'),('P3','Measured continuous median observation delay','Monitor freshness, backlog and checkpoint recovery; establish service-level objectives','Data Engineering','Median server-side observation ≤5 s under stated test conditions')]))
    add('Proposed targets are planning objectives, not achieved results. Start by verifying data completeness and payment state before escalating an anomaly. Record incident IDs, scope, timestamps, relevant logs, analyst disposition and actual outcomes; track investigation time, recurrence and remediation efficacy. Business owners should review these indicators alongside source-system availability, rather than interpreting synthetic transaction changes as revenue or customer behavior.')
    add('## 10. Limitations and production-readiness gates')
    add('The single-broker local demonstration has no high-availability certification. Production requires representative events, stronger delivery and crash-recovery testing, retention and access policies, authentication, infrastructure monitoring, incident escalation and a larger independent labelled evaluation. The cloud component is a bounded snapshot transfer, not a live Kafka connection. The frozen detector has low recall and precision; no autonomous business decisions are recommended. Financial recovery and analyst-cost scenarios are hypothetical. The dashboard distinguishes historical event time, accelerated synthetic time and wall-clock measurement. No new dependencies or paid cloud services were introduced in Phase 4.')
    add('## 11. Evidence and reproducibility')
    add(f"Phase 3 closure: {p3['checks_passed']}/27. Phase 4 closure: {p4['checks_passed']}/26; {p4['regression_tests']} regression tests. Canonical evidence: `output/phase3_completion_report.json`, `output/phase4_completion_report.json`, `output/business_impact/business_impact_report.json`, `output/evaluation/heldout_anomaly_evaluation.json`, `output/evaluation/anomaly_policy_freeze.json` and the Phase 3 monitoring snapshot. Source, policy and upstream artifact fingerprints are validated before report generation. Final notebook execution, repository privacy inspection and GitHub publication are separate Phase 5 tasks, not claimed as completed here.")
    return '\n\n'.join(parts)+'\n'


def main():
    paths={'p3':OUT/'phase3_completion_report.json','p4':OUT/'phase4_completion_report.json','b':OUT/'business_impact/business_impact_report.json','ev':OUT/'evaluation/heldout_anomaly_evaluation.json','freeze':OUT/'evaluation/anomaly_policy_freeze.json'}
    p3=read(paths['p3']);p4=read(paths['p4']);b=read(paths['b']);ev=read(paths['ev']);freeze=read(paths['freeze'])
    paths['snapshot']=OUT/'alerts'/p3['run_id']/'monitoring_snapshot.json'
    inputs={str(p.relative_to(ROOT)):sha(p) for p in paths.values()}
    verify_hashes(ROOT,p4['artifact_sha256']); verify_hashes(ROOT,b['input_sha256']);verify_hashes(OUT/'business_impact',b['artifact_sha256'])
    need(sha(paths['b'])==p4['business_impact_sha256'],'Business report fingerprint mismatch')
    need(sha(paths['freeze'])==p3['policy_sha256']==p4['policy_sha256'],'Policy fingerprint mismatch')
    need(sha(paths['snapshot'])==p3['monitoring_snapshot_sha256'],'Monitoring snapshot fingerprint mismatch')
    snapshot=read(paths['snapshot']); report=render(p3,p4,b,ev,freeze,snapshot)
    need(all(sha(ROOT/name)==v for name,v in inputs.items()),'Inputs changed during report generation')
    dest=OUT/'reports';dest.mkdir(parents=True,exist_ok=True); path=dest/'executive_decision_report.md';tmp=path.with_suffix('.md.tmp');tmp.write_text(report,encoding='utf-8',newline='\n');tmp.replace(path)
    qa=dict(overall_status='PASS',words=len(report.split()),report_sha256=sha(path),input_sha256=inputs,incident_count=6,missed_observation_count=7,segment_count=17)
    qp=dest/'executive_report_qa.json';tmp=qp.with_suffix('.json.tmp');tmp.write_text(json.dumps(qa,indent=2),encoding='utf-8');tmp.replace(qp)
    print('Phase 3 and Phase 4 evidence fingerprints | PASS');print('KPI, segment, incident and evaluation reconciliation | PASS');print('Report:',path);print('Report words:',qa['words']);print('Report SHA-256:',qa['report_sha256']);print('===== EXECUTIVE BUSINESS REPORT: PASS =====')

if __name__=='__main__':main()
