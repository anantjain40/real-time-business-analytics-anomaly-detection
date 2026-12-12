"""Isolated continuous synthetic demo. All money is integer paise; retained state is bounded."""
import hashlib, json, re
from decimal import Decimal
from pathlib import Path
from live_contract import ROOT, TOPIC, PARTITION, atomic, read, now, sha, contract
from scenario_contract import encode, make_event
from anomaly_evaluation import source
from anomaly_detection import SCOPES, grid, score_windows, utc
from gold_reference import aggregate, totals, epoch, METRICS, result_map
from silver_validation import classify_payload

BASE=ROOT/'output/continuous_demo'
RATE=5
LIMIT=999999 # six-digit ID contract; unique within a run
KEEP=60
ZERO='0'*64

def current():
    run=read(BASE/'current.json')['run_id']; assert re.fullmatch('[a-f0-9]{32}',run)
    folder=BASE/run; cfg=read(folder/'config.json'); assert cfg['run_id']==run
    return folder,cfg

def templates():
    by={s:[] for s in SCOPES if s!='ALL'}
    for i,r in enumerate(source(),1):
        if len(by[r['region']])<100:by[r['region']].append(dict(source_row_number=i,event=r))
    assert all(len(v)==100 for v in by.values());return by

def validate_config(cfg,policy,hash_):
    assert cfg['policy']==policy and cfg['policy_sha256']==hash_
    assert cfg['topic']==TOPIC and cfg['partition']==PARTITION
    assert type(cfg['start_offset']) is int and cfg['start_offset']>=0
    assert type(cfg['event_start']) is int and cfg['event_start']%300==0
    assert cfg['rate']==RATE and cfg['limit']==LIMIT and cfg['keep']==KEEP

def event_at(i,cfg,by,stamp):
    assert 0<=i<LIMIT
    w,j=divmod(i,20); region=SCOPES[1+j%5]
    item=by[region][(4*(w%25)+j//5)%100]
    e=make_event(item,cfg['run_id'],stamp)
    e.update(event_id=f'EVT-{i+1:06d}',order_id=f'ORD-{i+1:06d}',event_timestamp=utc(cfg['event_start']+15*i))
    for field in ('unit_price_inr','discount_amount_inr','order_value_inr'):
        e[field]=format(Decimal(e[field]),'.2f')
        if w%30==15 and e['payment_status']=='Successful':e[field]=format(Decimal(e[field])*20,'.2f')
    if w%30==22 and j<16:e['payment_status']='Failed'
    return e

def chain(prev,offset,raw):
    return hashlib.sha256(bytes.fromhex(prev)+offset.to_bytes(8,'big')+hashlib.sha256(raw).digest()).hexdigest()

def empty(cfg):
    return dict(run_id=cfg['run_id'],generation=0,received=0,last_offset=cfg['start_offset']-1,chain=ZERO,metrics=dict.fromkeys(METRICS,0),groups=[],recent_alerts=[],alert_count=0,finalized_gold_count=0,last_finalized=cfg['event_start']-300,last_batch_id=-1,last_batch=[],published_at_utc=None,history=[],last_event_utc=None,watermark_utc=None)

def decode(rec,i,cfg,by,domains):
    offset,key,raw=rec;assert offset==cfg['start_offset']+i,'Kafka offset gap or unrelated publication'
    errors,row=classify_payload(raw,key,cfg['run_id'],domains);assert not errors,errors
    assert json.loads(raw)==event_at(i,cfg,by,row['producer_timestamp_utc']),'Unexpected synthetic event'
    return row

def advance(old,records,batch_id,cfg,by,domains):
    """Pure batch transition. Retain 60 complete windows and open windows; retry last batch safely."""
    records=sorted(records,key=lambda r:r[0]);assert records
    identities=[[o,hashlib.sha256(k).hexdigest(),hashlib.sha256(v).hexdigest()] for o,k,v in records]
    if batch_id==old['last_batch_id']:
        assert identities==old['last_batch'],'Retry bytes differ';return old
    assert batch_id>old['last_batch_id'] and len(records)<=100
    assert old['received']+len(records)<=LIMIT
    rows=[decode(r,old['received']+i,cfg,by,domains) for i,r in enumerate(records)]
    g=result_map(old['groups']);delta=aggregate(rows)
    for k,v in delta.items():
        assert k[0]>old['last_finalized'],'New event in finalized window'
        acc=g.setdefault(k,[0]*len(METRICS))
        for i,n in enumerate(v):acc[i]+=n
    m={k:old['metrics'][k]+v for k,v in totals(delta).items()}
    assert totals(delta)==totals(delta,'REGIONS')
    last=epoch(rows[-1]['event_time']);cutoff=last-120
    final=(cutoff//300)*300-300
    final=max(final,cfg['event_start']-300)
    previous=old['last_finalized'];assert final>=previous
    recent=list(old['recent_alerts']);new=[];new_gold=0
    if final>previous:
        # All full windows have 20 overall and 4 per region. Therefore every
        # eligible metric has sufficient retained history; regional payment is always ineligible.
        start=max(cfg['event_start'],previous-(KEEP-1)*300)
        complete={k:v for k,v in g.items() if start<=k[0]<=final}
        for t in range(start,final+300,300):
            assert complete[(t,'ALL')][0]==20
            assert all(complete[(t,s)][0]==4 for s in SCOPES[1:])
        _,alerts=score_windows(grid(complete,start,final+300,start,final+300),cfg['run_id'],cfg['policy'])
        new=[a for a in alerts if epoch(a['window_start'])>previous]
        recent+=new
        new_gold=sum(previous<k[0]<=final for k in g)
    keep_from=max(cfg['event_start'],final-(KEEP-1)*300)
    recent=[a for a in recent if epoch(a['window_start'])>=keep_from]
    groups=[dict(window_start=utc(t),window_end=utc(t+300),scope=s,**dict(zip(METRICS,v))) for (t,s),v in sorted(g.items()) if t>=keep_from]
    assert len(groups)<=6*(KEEP+2)
    h=old['chain']
    for o,k,v in records:h=chain(h,o,v)
    generation=old['generation']+1;received=old['received']+len(records);stamp=now()
    hist=(old['history']+[dict(generation=generation,received=received,alert_count=old['alert_count']+len(new),published_at_utc=stamp)])[-100:]
    return dict(run_id=cfg['run_id'],generation=generation,received=received,last_offset=records[-1][0],chain=h,metrics=m,groups=groups,recent_alerts=recent,alert_count=old['alert_count']+len(new),finalized_gold_count=old['finalized_gold_count']+new_gold,last_finalized=final,last_batch_id=batch_id,last_batch=identities,published_at_utc=stamp,history=hist,last_event_utc=utc(last),watermark_utc=utc(cutoff))
