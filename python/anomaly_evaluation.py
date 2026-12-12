"""Chronological synthetic event-level scenario evaluation; no Kafka publications."""
import argparse
import csv
import hashlib
import json
import time
from collections import Counter
from decimal import Decimal
from pathlib import Path

from anomaly_detection import POLICY, grid, score_windows, utc
from gold_reference import aggregate, epoch, totals, METRICS

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / 'data/sales_transactions.csv'
OUT = ROOT / 'output/evaluation'
SOURCE_HASH = 'dba43ace7cac40937d03ac1af7824938d3b273004f77ff58a650c62cb8f88ce8'
START = epoch('2026-10-01T00:00:00Z')
DEV_START = START + 86400
TEST_START = START + 3*86400
END = START + 5*86400


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_text(encoding='utf-8-sig'))


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + '.tmp')
    tmp.write_text(json.dumps(value, indent=2, allow_nan=False), encoding='utf-8')
    tmp.replace(path)


def scenario(name, split, day, hour, kind, intensity):
    t = epoch(f'2026-10-{day:02}T{hour:02}:00:00Z')
    targets = {'VALUE_SPIKE': {'successful_value_paise':'SPIKE'},
               'ORDER_DROP': {'valid_orders':'DROP','successful_value_paise':'DROP'},
               'PAYMENT_SURGE': {'payment_failure_rate_pct':'SPIKE'}}[kind]
    return dict(id=name, split=split, start=t, end=t+900, scope='ALL',
                kind=kind, intensity=intensity, targets=targets)


def scenarios(split):
    if split == 'development':
        return [scenario('D1',split,2,10,'VALUE_SPIKE',5),
                scenario('D2',split,2,14,'ORDER_DROP',4),
                scenario('D3',split,2,16,'PAYMENT_SURGE',3)]
    assert split == 'heldout'
    return [scenario('H1',split,4,10,'VALUE_SPIKE',4),
            scenario('H2',split,5,14,'ORDER_DROP',5),
            scenario('H3',split,5,16,'PAYMENT_SURGE',3)]


def source():
    assert sha(SOURCE) == SOURCE_HASH
    with SOURCE.open(encoding='utf-8', newline='') as f:
        rows = list(csv.DictReader(f))
    assert len(rows)==15000 and len({r['event_id'] for r in rows})==15000
    assert [epoch(r['event_timestamp']) for r in rows] == sorted(epoch(r['event_timestamp']) for r in rows)
    return rows


def normalize(r):
    return dict(event_id=r['event_id'], event_time=r['event_timestamp'], region=r['region'],
                payment_status=r['payment_status'], quantity=int(r['quantity']),
                order_value_paise=int(Decimal(r['order_value_inr'])*100))


def inject(rows, plan):
    """Modify actual transaction copies; manifest labels never enter detector rows."""
    stats = {s['id']:Counter() for s in plan}
    counters = Counter(); out=[]
    for i, original in enumerate(rows,1):
        r = dict(original); t=epoch(r['event_timestamp']); w=t-t%300
        active=[s for s in plan if s['start']<=t<s['end']]
        assert len(active)<=1
        if active:
            s=active[0]; key=(s['id'],w); j=counters[key]; counters[key]+=1
            c=stats[s['id']]; c['original_events']+=1
            if s['kind']=='ORDER_DROP' and j%s['intensity']!=0:
                c['removed_events']+=1; continue
            if s['kind']=='VALUE_SPIKE' and r['payment_status']=='Successful':
                for col in ('unit_price_inr','discount_amount_inr','order_value_inr'):
                    r[col]=format(Decimal(r[col])*s['intensity'],'.2f')
                c['modified_events']+=1
            if s['kind']=='PAYMENT_SURGE' and j%s['intensity']!=0 and r['payment_status']=='Successful':
                r['payment_status']='Failed'; c['modified_events']+=1
            c['retained_events']+=1
        for col in ('unit_price_inr','discount_amount_inr','order_value_inr'):
            r[col]=format(Decimal(r[col]),'.2f')
        assert Decimal(r['unit_price_inr'])*int(r['quantity'])-Decimal(r['discount_amount_inr'])==Decimal(r['order_value_inr'])
        out.append((i,r))
    assert len(out)+sum(c['removed_events'] for c in stats.values())==len(rows)
    assert len({r['event_id'] for _,r in out})==len(out)
    return out, {k:dict(v) for k,v in stats.items()}


def labels(plan):
    result={}
    for s in plan:
        for t in range(s['start'],s['end'],300):
            for metric,direction in s['targets'].items():
                key=(utc(t),'ALL',metric)
                assert key not in result
                result[key]=(s['id'],direction)
    return result


def key(r):
    return (r['window_start'],r['business_scope'],r['metric_name'])


def divide(a,b):
    return a/b if b else None


def evaluate(scores, alerts, plan, start, end):
    truth=labels(plan)
    pop={key(r):r for r in scores if r['business_scope']=='ALL' and utc(start)<=r['window_start']<utc(end)}
    assert set(truth)<=set(pop)
    selected=[a for a in alerts if key(a) in pop]
    pred={key(a) for a in selected}; eligible={k for k,r in pop.items() if r['status'] in ('NORMAL','ALERT')}
    assert pred<=eligible and len(pred)==len(selected)
    positive=set(truth); tp=pred&positive; fp=pred-positive; fn=positive-pred
    eligible_fn=fn&eligible; suppressed=fn-eligible
    tn=eligible-positive-pred
    assert len(eligible)==len(tp)+len(fp)+len(eligible_fn)+len(tn)
    p=divide(len(tp),len(pred)); r=divide(len(tp),len(positive))
    er=divide(len(tp),len(positive&eligible))
    incidents=[]
    for s in plan:
        targets={k for k,v in truth.items() if v[0]==s['id']}
        matched=sorted(targets&pred)
        correct=[k for k in matched if pop[k]['alert_direction']==truth[k][1]]
        first=epoch(correct[0][0]) if correct else None
        incidents.append(dict(id=s['id'],kind=s['kind'],target_windows=len(targets),eligible_targets=len(targets&eligible),
                              detected=bool(correct),matched_windows=len(matched),direction_correct_windows=len(correct),
                              first_detected_window_utc=utc(first) if first is not None else None,
                              event_time_delay_to_window_end_seconds=first+300-s['start'] if first is not None else None))
    report=dict(population=len(pop),eligible=len(eligible),suppressed=len(pop)-len(eligible),labelled=len(positive),
                eligible_labelled=len(positive&eligible),alerts=len(pred),tp=len(tp),fp=len(fp),fn_all=len(fn),
                fn_eligible=len(eligible_fn),fn_suppressed=len(suppressed),tn=len(tn),precision=p,recall_all=r,
                recall_eligible=er,f1_all=divide(2*len(tp),2*len(tp)+len(fp)+len(fn)),
                fpr_eligible=divide(len(fp),len(fp)+len(tn)),
                incident_detection_rate=divide(sum(i['detected'] for i in incidents),len(incidents)),
                eligible_incident_detection_rate=divide(sum(i['detected'] for i in incidents),sum(i['eligible_targets']>0 for i in incidents)),
                direction_mismatches=sum(pop[k]['alert_direction']!=truth[k][1] for k in tp),
                duplicate_alerts=len(selected)-len({a['alert_id'] for a in selected}),
                alert_duplication_rate=divide(len(selected)-len({a['alert_id'] for a in selected}),len(selected)),incidents=incidents,
                status_counts=dict(Counter(r['status'] for r in pop.values())))
    detail=[dict(v,ground_truth=k in truth,incident_id=truth[k][0] if k in truth else None,
                 expected_direction=truth[k][1] if k in truth else None,
                 outcome='TP' if k in tp else 'FP' if k in fp else 'FN_SUPPRESSED' if k in suppressed else 'FN' if k in fn else 'TN' if k in tn else 'UNSCORED') for k,v in pop.items()]
    return report,detail


def run_score(rows, policy, run):
    group=aggregate(normalize(r) for _,r in rows)
    last=epoch(rows[-1][1]['event_timestamp'])
    finish=last//300*300+300
    start=epoch(rows[0][1]['event_timestamp'])
    # Source coverage is known for the complete replay plan, including deliberate omissions.
    # Outer windows remain conservative and unscored.
    g=list(grid(group, START, finish, start, last))
    s,a=score_windows(g,run,policy)
    return group,s,a


def receipt():
    return {n:sha(ROOT/'python'/n) for n in ('anomaly_detection.py','gold_reference.py','anomaly_evaluation.py')}


def write_detail(path, detail):
    with path.open('w',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(detail[0]));w.writeheader();w.writerows(detail)


def develop(rows):
    plan=scenarios('development'); portion=[r for r in rows if epoch(r['event_timestamp'])<TEST_START]
    modified, stats=inject(portion,plan)
    candidates=[]
    for history,z in [(12,2.5),(12,3.0),(20,2.5),(20,3.0),(20,3.5)]:
        p=dict(POLICY,history=history,z_threshold=z,version=f'dev-h{history}-z{z}')
        _,s,a=run_score(modified,p,p['version']); m,_=evaluate(s,a,plan,DEV_START,TEST_START)
        candidates.append(dict(policy=p,metrics=m))
    # Rank by all-label F1 (suppressed positives still count as misses), then fewer FPs, then candidate order.
    best=max(candidates,key=lambda c: (c['metrics']['f1_all'] or 0,-c['metrics']['fp']))
    final=dict(best['policy'],version='frozen-v1')
    freeze=dict(source_sha256=sha(SOURCE),code_sha256=receipt(),policy=final,development_plan=plan,
                development_counts=stats,development_period=[utc(DEV_START),utc(TEST_START)],
                heldout_period=[utc(TEST_START),utc(END)],selection_rule='Max all-label F1, then fewer FP, then listed order',
                candidates=candidates,heldout_labels_used_for_selection=False,overall_status='PASS')
    path=OUT/'anomaly_policy_freeze.json'
    if path.exists():
        assert read(path)==freeze,'Existing policy differs: do not overwrite a held-out policy'
    else: save(path,freeze)
    print('\n===== DEVELOPMENT POLICY SELECTION =====')
    for c in candidates:
        m=c['metrics']; print(c['policy']['version'], 'TP',m['tp'],'FP',m['fp'],'FN',m['fn_all'],'F1',round(m['f1_all'] or 0,6))
    print('Frozen policy:',final); print('Freeze SHA-256:',sha(path)); print('===== DEVELOPMENT FREEZE: PASS =====')


def heldout(rows):
    fp=OUT/'anomaly_policy_freeze.json'; freeze_hash=sha(fp); f=read(fp)
    assert f['overall_status']=='PASS' and f['source_sha256']==sha(SOURCE) and f['code_sha256']==receipt()
    assert f['development_plan']==scenarios('development')
    plan=scenarios('heldout'); combined=f['development_plan']+plan
    modified,stats=inject(rows,combined)
    start=time.perf_counter();g,s,a=run_score(modified,f['policy'],'scenario-evaluation-v1');duration=time.perf_counter()-start
    m,detail=evaluate(s,a,plan,TEST_START,END)
    # Static payment-only comparator on exactly the eligible payment population of the frozen detector.
    subset=[r for r in detail if r['metric_name']=='payment_failure_rate_pct' and r['status'] in ('ALERT','NORMAL')]
    def binary(pred):
        tp=sum(pred(r) and r['ground_truth'] for r in subset);fp=sum(pred(r) and not r['ground_truth'] for r in subset)
        fn=sum(not pred(r) and r['ground_truth'] for r in subset);tn=len(subset)-tp-fp-fn
        return dict(tp=tp,fp=fp,fn=fn,tn=tn,precision=divide(tp,tp+fp),recall=divide(tp,tp+fn),f1=divide(2*tp,2*tp+fp+fn),fpr=divide(fp,fp+tn))
    baseline=dict(population=len(subset),static_20_percent=binary(lambda r:r['current_value']>=20),rolling=binary(lambda r:r['status']=='ALERT'))
    # Verify all labels are supported by actual event-level changes vs original, not just manifest assertions.
    original=aggregate(normalize(r) for r in rows)
    for item in combined:
        for t in range(item['start'],item['end'],300):
            before=dict(zip(METRICS,original.get((t,'ALL'),[0]*len(METRICS))))
            after=dict(zip(METRICS,g.get((t,'ALL'),[0]*len(METRICS))))
            for metric,direction in item['targets'].items():
                def value(v): return v['failed_orders']/v['valid_orders'] if metric=='payment_failure_rate_pct' else v[metric]
                assert (value(after)>value(before) if direction=='SPIKE' else value(after)<value(before)), (item['id'],t,metric)
    assert sha(SOURCE)==SOURCE_HASH and sha(fp)==freeze_hash
    OUT.mkdir(parents=True,exist_ok=True)
    replay=OUT/'scenario_replay_plan.jsonl'
    with replay.open('w',encoding='utf-8') as handle:
        for i,r in modified: handle.write(json.dumps(dict(source_row_number=i,event=r),separators=(',',':'))+'\n')
    manifest=dict(scenarios=combined,counts=stats,source_rows=len(rows),replay_rows=len(modified),source_sha256=SOURCE_HASH,
                  replay_plan_sha256=sha(replay),injection_policy='Whole aligned 5-minute windows. Spike scales all successful order monetary fields; drop retains every nth order; payment flips successful orders at two of every three positions. No labels in replay payload.',
                  evaluation_scope='ALL only; regional scores are diagnostic',policy_freeze_sha256=sha(fp))
    save(OUT/'anomaly_injection_manifest.json',manifest)
    write_detail(OUT/'heldout_window_scores.csv',detail)
    save(OUT/'heldout_alerts.json',[v for v in a if v['business_scope']=='ALL' and utc(TEST_START)<=v['window_start']<utc(END)])
    report=dict(overall_status='PASS',mode='offline event-level replay reference; not Kafka/Spark scenario execution',policy=f['policy'],policy_freeze_sha256=sha(fp),
                source_sha256=SOURCE_HASH,metrics=m,payment_baseline=baseline,replay_counts=stats,reference_gold_rows=len(g),reference_kpis=totals(g),
                scoring_and_aggregation_wall_seconds=duration,alert_generation_latency_seconds=None,window_finalization_latency_seconds=None,
                limitations=['Synthetic labels only; naturally unusual non-injected windows count as false positives under this definition.', 'Prior exploratory full-source run exists; held-out injected scenarios were not used for selection, but underlying source is not entirely unseen.', 'Event-time delay is measured to detected window end, not real wall-clock alert delivery.', 'Regional observations and non-target secondary effects are not separately labelled; evaluation is organization-wide.'])
    save(OUT/'heldout_anomaly_evaluation.json',report)
    print('\n===== HELD-OUT ANOMALY EVALUATION =====')
    for k,v in m.items():
        if k not in ('incidents','status_counts'): print(f'{k}: {v}')
    for i in m['incidents']: print('Incident:',i)
    print('Static payment comparison:',baseline);print('Scenario replay rows:',len(modified));print('Reference KPI totals:',totals(g))
    print('Report:',OUT/'heldout_anomaly_evaluation.json'); print('===== HELD-OUT EVALUATION: PASS =====')


def main():
    p=argparse.ArgumentParser();p.add_argument('--stage',choices=['develop','heldout'],required=True);a=p.parse_args()
    rows=source()
    if a.stage=='develop': develop(rows)
    else: heldout(rows)

if __name__=='__main__':main()
