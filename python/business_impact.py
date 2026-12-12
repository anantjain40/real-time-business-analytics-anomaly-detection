"""Read-only investigation of the accepted scenario replay; exports new business artifacts."""
import csv
from collections import Counter, defaultdict
from decimal import Decimal, ROUND_HALF_UP
from anomaly_evaluation import source, normalize, evaluate, key, START, TEST_START, END, DEV_START, utc, sha, read, save
from scenario_contract import ROOT, OUT, load_contract, require
from gold_reference import aggregate, totals, METRICS, epoch

DEST=ROOT/'output/business_impact'

def money(n):
    return str((Decimal(n)/100).quantize(Decimal('0.01'),rounding=ROUND_HALF_UP))

def ratio(a,b):
    return 100*a/b if b else None

def interval(g,s):
    return dict(zip(METRICS,[sum(g.get((t,'ALL'),[0]*len(METRICS))[i] for t in range(s['start'],s['end'],300)) for i in range(len(METRICS))]))

def gates(row,policy):
    if row['status']!='NORMAL': return []
    metric=row['metric_name']; direction=row['expected_direction']; mean=row['baseline_value']; z=row['anomaly_score']; dev=row['deviation_pct']
    if metric not in ('valid_orders','successful_value_paise'):
        raise AssertionError('Unexpected missed payment observation; inspect rather than infer')
    minimum=policy['min_mean_orders'] if metric=='valid_orders' else policy['min_mean_value_paise']
    failures=[]
    if mean<minimum: failures.append('MIN_BASELINE')
    threshold=policy['drop_pct'] if direction=='DROP' else policy['spike_pct']
    sign=-1 if direction=='DROP' else 1
    if dev is None or sign*dev<threshold: failures.append('PERCENT_DEVIATION')
    if z is not None and sign*z<policy['z_threshold']: failures.append('DIRECTIONAL_Z_SCORE')
    assert failures, row
    return failures

def segment(rows,field):
    groups=defaultdict(list)
    for r in rows: groups[r[field]].append(normalize(r))
    out=[]
    total_success=sum(r['order_value_paise'] for v in groups.values() for r in v if r['payment_status']=='Successful')
    total_fail=sum(r['payment_status']=='Failed' for v in groups.values() for r in v)
    for label, rr in groups.items():
        k=totals(aggregate(rr)); out.append(dict(dimension=field,segment=label,**k,
            failure_rate_pct=ratio(k['failed_orders'],k['valid_orders']),
            successful_value_share_pct=ratio(k['successful_value_paise'],total_success),
            failed_order_share_pct=ratio(k['failed_orders'],total_fail)))
    assert sum(r['valid_orders'] for r in out)==len(rows)
    assert sum(r['successful_value_paise'] for r in out)==total_success
    assert sum(r['failed_orders'] for r in out)==total_fail
    return sorted(out,key=lambda r:(-r['failed_value_paise'],r['segment']))

def calculate(original_rows,plan,manifest,policy,scores,alerts):
    original=aggregate(normalize(r) for r in original_rows); derived=aggregate(normalize(p['event']) for p in plan)
    baseline, replay=totals(original),totals(derived)
    devplan=[s for s in manifest['scenarios'] if s['split']=='development']; held=[s for s in manifest['scenarios'] if s['split']=='heldout']
    dm,dd=evaluate(scores,alerts,devplan,DEV_START,TEST_START); hm,hd=evaluate(scores,alerts,held,TEST_START,END)
    outcomes={i['id']:i for i in dm['incidents']+hm['incidents']}
    incidents=[]
    for s in manifest['scenarios']:
        a,b=interval(original,s),interval(derived,s); d={k:b[k]-a[k] for k in METRICS}
        incidents.append(dict(id=s['id'],split=s['split'],kind=s['kind'],start_utc=utc(s['start']),end_utc=utc(s['end']),
            before=a,after=b,delta=d,before_failure_pct=ratio(a['failed_orders'],a['valid_orders']),after_failure_pct=ratio(b['failed_orders'],b['valid_orders']),
            modified_events=manifest['counts'][s['id']].get('modified_events',0),omitted_events=manifest['counts'][s['id']].get('removed_events',0),detection=outcomes[s['id']]))
    delta={k:replay[k]-baseline[k] for k in METRICS}
    assert all(sum(r['delta'][k] for r in incidents)==delta[k] for k in METRICS)
    misses=[]
    for r in hd:
        if r['outcome'] in ('FN','FN_SUPPRESSED'):
            misses.append(dict(r,failed_gates=gates(r,policy) if r['status']=='NORMAL' else [r['status']]))
    assert len(misses)==hm['fn_all']==7
    false=[r for r in hd if r['outcome']=='FP']; assert len(false)==hm['fp']==17
    breakdown=[]
    for kind in ('VALUE_SPIKE','ORDER_DROP','PAYMENT_SURGE'):
        rows=[r for r in incidents if r['kind']==kind]
        breakdown.append(dict(kind=kind,delta={k:sum(r['delta'][k] for r in rows) for k in METRICS}))
    exposure=next(r['delta']['failed_value_paise'] for r in breakdown if r['kind']=='PAYMENT_SURGE')
    exposure_h=next(r['delta']['failed_value_paise'] for r in incidents if r['id']=='H3')
    recover=[]
    for rate in (10,25,40,50):
        for margin in (15,25,35):
            v=Decimal(exposure)*rate/100; contribution=v*margin/100
            recover.append(dict(recovery_pct=rate,assumed_contribution_margin_pct=margin,exposure_paise=exposure,recovered_value_inr=money(v),hypothetical_contribution_inr=money(contribution)))
    workload=[dict(minutes_per_alert=n,all_review_hours=hm['alerts']*n/60,nonlabel_review_hours=hm['fp']*n/60) for n in (5,10,15)]
    rows=[x['event'] for x in plan]; segments=[r for dim in ('region','product_category','sales_channel','payment_method') for r in segment(rows,dim)]
    return dict(baseline=baseline,replay=replay,delta=delta,incidents=incidents,kind_bridge=breakdown,development=dm,heldout=hm,misses=misses,false_alerts=false,
        false_alerts_by_metric=dict(Counter(r['metric_name'] for r in false)),misses_by_gate=dict(Counter(g for r in misses for g in r['failed_gates'])),
        incremental_payment_exposure_paise=exposure,heldout_payment_exposure_paise=exposure_h,recovery_scenarios=recover,review_workload=workload,segments=segments,
        limitations=['Synthetic interventions, not actual revenue, realized losses or customer behavior.','Payment exposure is added failed-payment value from the two payment interventions only. Recovery rates and margins are assumptions, not forecasts; costs excluded.','Nonlabel alerts are false positives relative to the synthetic label definition only.','Event-time delay is distinct from wall-clock latency.','No policy changes or held-out retuning.'])

def csvout(path,rows):
    assert rows
    tmp=path.with_suffix('.tmp')
    with tmp.open('w',encoding='utf-8',newline='') as h:
        w=csv.DictWriter(h,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    tmp.replace(path)

def main():
    f,m,ref,plan,groups=load_contract()
    phase=ROOT/'output/phase3_completion_report.json'; p=read(phase)
    snap=ROOT/'output/alerts'/p['run_id']/'monitoring_snapshot.json'; s=read(snap)
    paths=[phase,snap,OUT/'anomaly_policy_freeze.json',OUT/'scenario_replay_plan.jsonl',OUT/'anomaly_injection_manifest.json',OUT/'heldout_anomaly_evaluation.json',ROOT/'data/sales_transactions.csv']
    hashes={str(x.relative_to(ROOT)):sha(x) for x in paths}
    require(p['overall_status']==s['overall_status']=='PASS' and p['checks_passed']==27 and p['checks_failed']==0,'Actual Phase 3 closure')
    require(sha(snap)==p['monitoring_snapshot_sha256'] and s['run_id']==p['run_id'] and s['policy']==f['policy'] and p['policy_sha256']==m['policy_freeze_sha256'],'Frozen monitoring snapshot and policy')
    require(p['business_metrics']==totals(groups)==ref['reference_kpis'] and len(s['alerts'])==p['all_scope_alerts']==290 and len(s['scores'])==25920,'Actual replay counts and metrics')
    require(len({key(r) for r in s['scores']})==25920 and len({a['alert_id'] for a in s['alerts']})==290,'Unique scores and alert identities')
    result=calculate(source(),plan,m,f['policy'],s['scores'],s['alerts'])
    require(result['heldout']==p['heldout_metrics']==ref['metrics'],'Actual held-out evaluation reproduced')
    require(result['delta']['valid_orders']==-66 and result['delta']['successful_value_paise']==224411772 and result['delta']['failed_value_paise']==30782677,'Six-incident financial bridge')
    require(result['misses_by_gate']=={'DIRECTIONAL_Z_SCORE':7},'All seven missed observations diagnosed')
    require(result['incremental_payment_exposure_paise']==31817466 and result['heldout_payment_exposure_paise']==7948641,'Payment intervention exposure')
    require(hashes=={str(x.relative_to(ROOT)):sha(x) for x in paths},'Frozen upstream artifacts unchanged')
    DEST.mkdir(parents=True,exist_ok=True)
    incident_rows=[]
    for r in result['incidents']:
        incident_rows.append(dict(id=r['id'],split=r['split'],kind=r['kind'],start_utc=r['start_utc'],end_utc=r['end_utc'],detected=r['detection']['detected'],matched_observations=r['detection']['matched_windows'],labelled_observations=r['detection']['target_windows'],**{f'{t}_{k}':v for t in ('before','after','delta') for k,v in r[t].items()}))
    files={'incident_impacts.csv':incident_rows,'missed_observations.csv':[dict(r,failed_gates=';'.join(r['failed_gates'])) for r in result['misses']], 'nonlabel_alerts.csv':result['false_alerts'],'segment_performance.csv':result['segments'],'recovery_scenarios.csv':result['recovery_scenarios'],'review_workload.csv':result['review_workload']}
    for name,rows in files.items(): csvout(DEST/name,rows)
    result.update(overall_status='PASS',run_id=p['run_id'],policy_sha256=p['policy_sha256'],input_sha256=hashes,artifact_sha256={n:sha(DEST/n) for n in files},development_candidates=[{'policy':c['policy'],'metrics':{k:c['metrics'][k] for k in ('tp','fp','fn_all','f1_all')}} for c in f['candidates']])
    save(DEST/'business_impact_report.json',result)
    for r in result['incidents']: print(r['id'],r['kind'],'orders',r['before']['valid_orders'],'->',r['after']['valid_orders'],'successful value change INR',money(r['delta']['successful_value_paise']),'detected',r['detection']['detected'])
    print('Missed observation gates:',result['misses_by_gate']); print('Nonlabel alerts by metric:',result['false_alerts_by_metric']); print('Incremental payment exposure INR:',money(result['incremental_payment_exposure_paise']));print('Report:',DEST/'business_impact_report.json');print('===== BUSINESS IMPACT INVESTIGATION: PASS =====')

if __name__=='__main__': main()
