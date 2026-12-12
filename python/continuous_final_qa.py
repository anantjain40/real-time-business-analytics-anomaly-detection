"""Check actual stopped run, bounded state and observed dashboard changes."""
from continuous_contract import *
from datetime import datetime
import statistics

def main():
    _,policy,hash_,domains=contract();folder,cfg=current();validate_config(cfg,policy,hash_)
    p=read(folder/'publisher.json');c=read(folder/'complete.json');s=read(folder/'snapshot.json')
    assert p['overall_status']==c['overall_status']=='PASS' and all(x['run_id']==cfg['run_id'] for x in (p,c,s))
    assert sha(folder/'snapshot.json')==c['snapshot_sha256'] and sha(folder/'publisher.json')==c['publisher_sha256']
    n=s['received'];assert n==p['acknowledged']==c['received'] and n>=3
    assert s['chain']==p['chain'] and s['metrics']==p['metrics'] and s['last_offset']==cfg['start_offset']+n-1
    assert s['last_batch_id'] in c['commits'] and s['metrics']['valid_orders']==n
    assert s['metrics']['successful_orders']+s['metrics']['failed_orders']==n
    assert s['metrics']['successful_value_paise']+s['metrics']['failed_value_paise']==s['metrics']['total_order_value_paise']
    print('Acknowledged Kafka bytes, committed offsets and cumulative metrics | PASS')
    # Independent deterministic business totals: no historical report is modified.
    by=templates();expected=dict.fromkeys(METRICS,0)
    stamp=utc(cfg['event_start'])
    for i in range(n):
        e=event_at(i,cfg,by,stamp);v=int(Decimal(e['order_value_inr'])*100);ok=e['payment_status']=='Successful'
        vals=(1,int(ok),int(not ok),e['quantity'],v,v if ok else 0,0 if ok else v)
        for k,x in zip(METRICS,vals):expected[k]+=x
    assert expected==s['metrics']
    last=cfg['event_start']+15*(n-1);final=max((last-120)//300*300-300,cfg['event_start']-300)
    assert s['last_finalized']==final and s['finalized_gold_count']==6*((final-cfg['event_start'])//300+1)
    assert len(s['groups'])<=6*(KEEP+2) and len(s['history'])<=100
    assert len({a['alert_id'] for a in s['recent_alerts']})==len(s['recent_alerts'])<=s['alert_count']
    print('Independent business totals, finalized windows and bounded state | PASS')
    sessions=[]
    for path in (folder/'observations').glob('*.json'):
        obs=read(path)
        if len(obs)>=3 and obs[-1]['generation']==s['generation'] and obs[-1]['received']==n:
            assert all(a['generation']<b['generation'] and a['received']<b['received'] and a['alert_count']<=b['alert_count'] for a,b in zip(obs,obs[1:]))
            sessions.append(obs)
    assert sessions,'Keep same Continuous Live browser session open during replay and final drain; need >=3 changing observations including final'
    obs=max(sessions,key=len);delays=[(datetime.fromisoformat(x['observed_at_utc'])-datetime.fromisoformat(x['published_at_utc'])).total_seconds() for x in obs]
    assert min(delays)>=0
    assert s['alert_count']>0 and any(x['alert_count']>0 and x['received']<n for x in obs),'Need an alert observed before final generation'
    print('Continuous dashboard observations | PASS',len(obs),'counts:',[x['received'] for x in obs])
    report=dict(overall_status='PASS',run_id=cfg['run_id'],policy_sha256=hash_,received=n,metrics=s['metrics'],generations=s['generation'],finalized_gold_rows=s['finalized_gold_count'],alerts=s['alert_count'],retained_gold_rows=len(s['groups']),observed_generations=len(obs),snapshot_to_fragment_seconds=dict(min=min(delays),median=statistics.median(delays),max=max(delays)),snapshot_sha256=c['snapshot_sha256'],measurement_note='Server-side observations, not browser paint; synthetic clock accelerated; final open windows not flushed')
    atomic(folder/'qa.json',report);print(json.dumps(report,indent=2));print('===== CONTINUOUS LIVE QA: PASS =====')
if __name__=='__main__':main()
