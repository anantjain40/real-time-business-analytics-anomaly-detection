"""Independent reconciliation and measured live fragment / alert observation latency."""
import base64,json,statistics,math
from datetime import datetime
from live_contract import *

def seconds(a,b):return (datetime.fromisoformat(b)-datetime.fromisoformat(a)).total_seconds()
def summary(values):
    assert values and min(values)>=0,values
    return dict(count=len(values),min_seconds=min(values),median_seconds=statistics.median(values),max_seconds=max(values))

# Statistical quantities can differ by a few floating-point rounding units across
# Python runtimes. Exact integer aggregates and business decisions never use tolerance.
REL_TOL = 1e-12
ABS_TOL = 1e-12
FLOAT_FIELDS = frozenset({'baseline_value', 'baseline_std', 'deviation_pct',
                          'absolute_deviation', 'anomaly_score'})

def reconcile_rows(actual, expected, label, ignore=()):
    assert len(actual)==len(expected), f'{label}: row count {len(actual)} != {len(expected)}'
    stats = {'rows':len(actual), 'tolerated_fields':0, 'max_absolute_difference_by_field':{}}
    for i,(a,b) in enumerate(zip(actual,expected)):
        assert set(a)==set(b), f'{label} row {i}: field sets differ'
        for k in sorted(a):
            if k in ignore:continue
            x,y=a[k],b[k]
            # Integers are exact even for derived quantities. Tolerance is only
            # permitted on the five declared statistics when a float is involved.
            numeric=(k in FLOAT_FIELDS and type(x) in (int,float) and type(y) in (int,float)
                     and (type(x) is float or type(y) is float))
            context=f'{label} row {i} {a.get("window_start")} {a.get("business_scope")} {a.get("metric_name")} {k}'
            if numeric:
                assert math.isfinite(x) and math.isfinite(y), f'{context}: nonfinite value'
                if x==y:continue
                assert math.isclose(x,y,rel_tol=REL_TOL,abs_tol=ABS_TOL), f'{context}: actual={x!r}; reference={y!r}; delta={x-y!r}'
                diff=abs(x-y); stats['tolerated_fields']+=1
                maxima=stats['max_absolute_difference_by_field'];maxima[k]=max(maxima.get(k,0),diff)
            else:
                assert type(x) is type(y) and x==y, f'{context}: actual={x!r}; reference={y!r}'
    return stats

def main():
    folder,cfg=current();items,policy,hash_,domains=contract();validate_config(cfg,items,policy,hash_)
    done=read(folder/'complete.json');pub=read(folder/'publisher.json');ready=read(folder/'ready.json');snap=read(folder/'snapshot.json')
    assert done['overall_status']==pub['overall_status']=='PASS' and done['run_id']==pub['run_id']==snap['run_id']==cfg['run_id']==ready['run_id']
    assert done['query_id']==ready['query_id'] and done['execution_id']==ready['execution_id'] and done['commits']
    assert sha(folder/'snapshot.json')==done['snapshot_sha256'] and sha(folder/'receipts.jsonl')==pub['receipts_sha256']
    records=journal(folder);rows=decode_records(records,cfg,items,domains);receipts=[json.loads(x) for x in (folder/'receipts.jsonl').read_text(encoding='utf-8').splitlines()]
    assert len(records)==len(receipts)==pub['acknowledged']==527
    for raw,receipt,row in zip(records,receipts,rows):
        assert raw['offset']==receipt['offset'] and raw['payload_sha256']==receipt['payload_sha256'] and row['event_id']==receipt['event_id'] and row['producer_timestamp_utc']==receipt['producer_timestamp_utc']
    assert sum(x['numInputRows'] for x in done['progress'])==527
    print('Actual Kafka receipts, raw payloads, offsets and Spark input | PASS')
    ref=calculate(records,cfg,items,domains);assert snap['metrics']==ref['metrics']==dict(zip(METRICS,[527,499,28,841,401215278,390218551,10996727]))
    assert len(snap['gold'])==178, f"Unexpected Gold row count: {len(snap['gold'])}"
    gold_qa=reconcile_rows(snap['gold'],ref['gold'],'Gold')
    # Gold has no statistical fields; every integer paise, count, scope and window is exact.
    print('Exact finalized Gold rows | PASS',flush=True)
    score_qa=reconcile_rows(snap['scores'],ref['scores'],'Scores')
    print('Score numeric reconciliation:',json.dumps(score_qa),flush=True)
    assert len(snap['alerts'])==11, f"Unexpected alert count: {len(snap['alerts'])}"
    alert_qa=reconcile_rows(snap['alerts'],ref['alerts'],'Alerts',ignore=('alert_timestamp',))
    print('Alert numeric reconciliation:',json.dumps(alert_qa),flush=True)
    assert len({a['alert_id'] for a in snap['alerts']})==11
    print('Exact live Silver totals, finalized Gold and frozen alert decisions | PASS')
    generations=[read(p) for p in sorted((folder/'generations').glob('*.json'))];assert len(generations)==snap['generation']>=3
    assert [g['generation'] for g in generations]==list(range(1,len(generations)+1))
    assert all(a['received']<b['received'] and set(a['alert_ids'])<=set(b['alert_ids']) for a,b in zip(generations,generations[1:]))
    assert generations[-1]['received']==527 and generations[-1]['alert_ids']==[a['alert_id'] for a in snap['alerts']]
    # Verify every saved generation against its actual raw prefix, not merely final totals.
    for g in generations:
        sub=calculate(records[:g['received']],cfg,items,domains)
        assert sub['metrics']==g['metrics'] and sub['last_offset']==g['last_offset'] and [a['alert_id'] for a in sub['alerts']]==g['alert_ids']
    print('Every incremental generation and monotonic finalized alerts | PASS')
    # Each generation may be observed by more than one browser session. Require a single session with actual changing data.
    by={g['generation']:g for g in generations};candidates=[]
    for session in sorted((folder/'observations').glob('*')):
        if not session.is_dir():continue
        obs=[read(p) for p in sorted(session.glob('*.json'))]
        for o in obs:
            g=by[o['generation']];assert o['run_id']==cfg['run_id'] and o['session_id']==session.name and o['received']==g['received'] and o['alert_ids']==g['alert_ids'] and o['snapshot_published_at_utc']==g['published_at_utc']
        print('Observation session:',session.name,'| generations:',len(obs),'| counts:',[o['received'] for o in obs],flush=True)
        if len(obs)>=3 and obs[-1]['received']==527 and obs[0]['received']<527 and any(o['alert_ids'] and o['received']<527 for o in obs):candidates.append(obs)
    assert candidates,'Live observation evidence incomplete: require one browser session with >=3 generations, a pre-final alert, and final 527 rows. Do not fabricate or rerun over the original evidence.'
    obs=max(candidates,key=len);delay=[seconds(o['snapshot_published_at_utc'],o['observed_at_utc']) for o in obs]
    alert_delay=[];processing_delay=[]
    for a in snap['alerts']:
        first_seen=next(o for o in obs if a['alert_id'] in o['alert_ids'])
        alert_delay.append(seconds(a['alert_timestamp'],first_seen['observed_at_utc']))
        # Earliest actual event whose event time crosses window end + 120 seconds.
        trigger=next(r for r in rows if epoch(r['event_time'])>=epoch(a['window_end'])+120)
        processing_delay.append(seconds(trigger['producer_timestamp_utc'],a['alert_timestamp']))
    result=dict(numeric_reconciliation=dict(relative_tolerance=REL_TOL,absolute_tolerance=ABS_TOL,gold=gold_qa,scores=score_qa,alerts=alert_qa),overall_status='PASS',run_id=cfg['run_id'],policy_sha256=hash_,received=527,finalized_gold_rows=178,alerts=11,metrics=snap['metrics'],generations=len(generations),observed_generations=len(obs),observed_counts=[o['received'] for o in obs],snapshot_to_fragment_seconds=summary(delay),alert_creation_to_fragment_seconds=summary(alert_delay),finalization_trigger_production_to_alert_seconds=summary(processing_delay),measurement_note='Actual wall-clock server-side observations; not browser paint or historical event-time duration. Final incomplete windows not force-flushed.',snapshot_sha256=sha(folder/'snapshot.json'),complete_sha256=sha(folder/'complete.json'),publisher_sha256=sha(folder/'publisher.json'))
    atomic(folder/'live_qa.json',result);print(json.dumps(result,indent=2));print('===== LIVE DASHBOARD QA: PASS =====')
if __name__=='__main__':main()
