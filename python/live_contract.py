"""Bounded live demonstration: chronological single-partition replay, no frozen artifact edits."""
import base64, hashlib, json, os, re, time, uuid
from datetime import datetime, timezone
from pathlib import Path
from scenario_contract import load_contract, make_event, business_equal, ROOT, digest
from gold_reference import epoch, aggregate, totals, METRICS
from anomaly_detection import grid, score_windows, utc, publish
from silver_validation import classify_payload

LIVE=ROOT/'output/live_demo'
START=epoch('2026-10-02T08:00:00Z')
END=epoch('2026-10-02T10:45:00Z')
TOPIC='sales-events'
PARTITION=0

def now(): return datetime.now(timezone.utc).isoformat()
def read(p): return json.loads(Path(p).read_text(encoding='utf-8'))
def atomic(p,obj):
    p=Path(p);p.parent.mkdir(parents=True,exist_ok=True)
    tmp=p.with_name(p.name+'.'+uuid.uuid4().hex+'.tmp')
    try:
        with tmp.open('x',encoding='utf-8') as f:
            json.dump(obj,f,allow_nan=False,indent=2); f.flush();os.fsync(f.fileno())
        for i in range(10):
            try:os.replace(tmp,p);break
            except PermissionError:
                if i==9:raise
                time.sleep(.1)
    finally:
        if tmp.exists():tmp.unlink()

def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def current():
    run=read(LIVE/'current.json')['run_id'];assert re.fullmatch('[a-f0-9]{32}',run)
    folder=LIVE/run; cfg=read(folder/'config.json'); assert cfg['run_id']==run
    return folder,cfg

def select_plan(plan):
    items=[x for x in plan if START<=epoch(x['event']['event_timestamp'])<END]
    assert len(items)==527
    assert len({x['event']['event_id'] for x in items})==527
    assert [epoch(x['event']['event_timestamp']) for x in items]==sorted(epoch(x['event']['event_timestamp']) for x in items)
    return items

def contract():
    freeze,m,ref,plan,groups=load_contract()
    closure=read(ROOT/'output/phase3_completion_report.json')
    assert closure['overall_status']=='PASS'
    return select_plan(plan),freeze['policy'],m['policy_freeze_sha256'],read(ROOT/'output/dataset_freeze_manifest.json')['allowed_domains']

def validate_config(cfg,items,policy,hash_):
    assert cfg['policy']==policy and cfg['policy_sha256']==hash_ and cfg['planned']==len(items)
    assert cfg['topic']==TOPIC and cfg['partition']==PARTITION and type(cfg['start_offset']) is int and cfg['start_offset']>=0

def decode_records(records,cfg,items,domains):
    """Validate actual Kafka bytes and exact chronological planned prefix."""
    assert 0<len(records)<=len(items)
    normalized=[];last=None
    for i,r in enumerate(records):
        assert r['topic']==TOPIC and r['partition']==PARTITION and r['offset']==cfg['start_offset']+i
        raw=base64.b64decode(r['raw_b64'],validate=True);key=base64.b64decode(r['key_b64'],validate=True)
        assert digest(raw)==r['payload_sha256']
        errors,event=classify_payload(raw,key,cfg['run_id'],domains)
        assert not errors,(i,errors)
        assert business_equal(json.loads(raw),items[i],cfg['run_id'])
        t=epoch(event['event_time']);assert last is None or t>=last;last=t
        normalized.append(event)
    return normalized

def calculate(records,cfg,items,domains):
    rows=decode_records(records,cfg,items,domains);groups=aggregate(rows)
    first=epoch(rows[0]['event_time']);last=epoch(rows[-1]['event_time']);watermark=max(first,last-120)
    end=last//300*300+300
    gridrows=list(grid(groups,START,end,first,watermark))
    scores,alerts=score_windows(gridrows,cfg['run_id'],cfg['policy'])
    gold=[dict(window_start=utc(t),window_end=utc(t+300),scope=s,**dict(zip(METRICS,v))) for (t,s),v in sorted(groups.items()) if first<=t and t+300<=watermark]
    assert totals(groups)==totals(groups,'REGIONS')
    return dict(run_id=cfg['run_id'],policy=cfg['policy'],status='RUNNING',published_at_utc=now(),received=len(rows),planned=len(items),metrics=totals(groups),last_event_utc=utc(last),watermark_utc=utc(watermark),gold=gold,alerts=alerts,scores=scores,first_event_utc=utc(first),last_offset=records[-1]['offset'])

def persist(folder,cfg,items,domains,batch_id,records):
    """Persist each bounded raw micro-batch; replay same ID safely if callback retried."""
    if not records:return None
    p=folder/'batches'/f'{batch_id:012d}.json'; records=sorted(records,key=lambda r:r['offset'])
    identity=lambda r:{k:v for k,v in r.items() if k!='collected_at_utc'}
    if p.exists():assert [identity(x) for x in read(p)]==[identity(x) for x in records]
    else:
        # Validate complete prefix before committing a new raw journal batch.
        prior=journal(folder);decode_records(prior+records,cfg,items,domains);atomic(p,records)
    allrows=journal(folder); result=calculate(allrows,cfg,items,domains);result['generation']=len(list((folder/'batches').glob('*.json')))
    # Preserve exact previously scored finalized alerts; partial scores may evolve.
    snap=folder/'snapshot.json'
    if snap.exists():
        old=read(snap)
        assert old['generation']<=result['generation'] and old['received']<=result['received']
        if old['generation']==result['generation']:
            assert old['received']==result['received'];record_generation(folder,old);return old
    publish(snap,result)
    saved=read(snap);record_generation(folder,saved);return saved

def journal(folder):
    return [r for p in sorted((folder/'batches').glob('*.json')) for r in read(p)]


def record_generation(folder,snap):
    p=folder/'generations'/f"{snap['generation']:012d}.json"
    row={k:snap[k] for k in ('generation','received','published_at_utc','last_offset','metrics')}
    row['alert_ids']=[a['alert_id'] for a in snap['alerts']]
    if p.exists():assert read(p)==row
    else:atomic(p,row)
