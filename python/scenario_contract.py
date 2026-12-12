"""Frozen scenario replay contract; pure Python shared by Windows and Spark."""
import hashlib, json, re
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter
from anomaly_evaluation import (OUT, SOURCE, SOURCE_HASH, receipt, read, save, sha, source, inject, scenarios, normalize, evaluate, START, TEST_START, END)
from gold_reference import aggregate, totals, epoch
from anomaly_detection import grid, score_windows
from silver_validation import classify_payload, EVENT_COLUMNS
ROOT=Path(__file__).resolve().parents[1]
RUNS=ROOT/'output/scenario_runs'
POINTER=RUNS/'current.json'
FIRST=100
EXTRA=3

def utc_now(): return datetime.now(timezone.utc).isoformat()
def digest(raw): return hashlib.sha256(raw).hexdigest()
def require(ok,msg):
    if not ok: raise AssertionError(msg)
    print(msg+' | PASS',flush=True)

def load_contract():
    fp=OUT/'anomaly_policy_freeze.json'; p=OUT/'scenario_replay_plan.jsonl'
    f=read(fp); m=read(OUT/'anomaly_injection_manifest.json'); ref=read(OUT/'heldout_anomaly_evaluation.json')
    assert f['overall_status']==ref['overall_status']=='PASS'
    assert f['policy']==ref['policy'] and f['policy']['version']=='frozen-v1'
    assert f['code_sha256']==receipt()
    assert sha(SOURCE)==f['source_sha256']==m['source_sha256']==ref['source_sha256']==SOURCE_HASH
    assert sha(fp)==m['policy_freeze_sha256']==ref['policy_freeze_sha256']
    assert sha(p)==m['replay_plan_sha256']
    assert m['scenarios']==scenarios('development')+scenarios('heldout')
    plan=[json.loads(line) for line in p.read_text(encoding='utf-8').splitlines()]
    expected,counts=inject(source(),m['scenarios'])
    assert plan==[dict(source_row_number=i,event=r) for i,r in expected] and counts==m['counts']
    assert len(plan)==m['replay_rows']==14934
    groups=aggregate(normalize(x['event']) for x in plan)
    assert len(groups)==ref['reference_gold_rows']==6980 and totals(groups)==ref['reference_kpis']
    return f,m,ref,plan,groups

def current():
    run=read(POINTER)['run_id']; assert re.fullmatch('[a-f0-9]{32}',run)
    return run,RUNS/run

def make_event(item,run,stamp):
    event=dict(item['event']); event['quantity']=int(event['quantity'])
    event.update(replay_run_id=run,producer_timestamp_utc=stamp,schema_version='1.0',replay_mode='anomaly',source_row_number=item['source_row_number'])
    assert set(event)==set(EVENT_COLUMNS)
    return event

def encode(event): return json.dumps(event,separators=(',',':'),ensure_ascii=False).encode('utf-8')
def business_equal(event,item,run):
    return event==make_event(item,run,event['producer_timestamp_utc'])

def get_receipts(folder):
    stages=[read(folder/f'publish_{i}.json') for i in (1,2)]
    records=[r for s in stages for r in s['receipts']]
    assert all(s['overall_status']=='PASS' for s in stages)
    assert len(records)==14934+EXTRA and len({(r['partition'],r['offset']) for r in records})==len(records)
    assert Counter(r['kind'] for r in records)=={'business':14934,'duplicate':1,'malformed':1,'invalid_quantity':1}
    return stages,records

def bounds(receipts):
    by={}
    for r in receipts: by.setdefault(str(r['partition']),[]).append(r['offset'])
    assert set(by)=={'0','1'}
    for v in by.values(): assert sorted(v)==list(range(min(v),max(v)+1))
    return ({'sales-events':{p:min(v) for p,v in by.items()}},{'sales-events':{p:max(v)+1 for p,v in by.items()}})

def score_actual(groups,plan,run,policy):
    first=epoch(plan[0]['event']['event_timestamp']); last=epoch(plan[-1]['event']['event_timestamp'])
    rows=list(grid(groups,START,last//300*300+300,first,last))
    scores,alerts=score_windows(rows,run,policy)
    metrics,detail=evaluate(scores,alerts,scenarios('heldout'),TEST_START,END)
    return scores,alerts,metrics,detail
