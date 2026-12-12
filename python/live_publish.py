"""Initialize isolated live run and publish the bounded frozen plan at 5 events/s."""
import argparse,time,uuid
from live_contract import *
from scenario_contract import encode

def main():
    from kafka import KafkaConsumer,KafkaProducer,TopicPartition
    p=argparse.ArgumentParser();p.add_argument('--stage',choices=['init','publish'],required=True);a=p.parse_args()
    items,policy,hash_,domains=contract();tp=TopicPartition(TOPIC,PARTITION)
    def offset():
        c=KafkaConsumer(bootstrap_servers=['127.0.0.1:9092'],group_id=None,enable_auto_commit=False,request_timeout_ms=60000)
        try:return c.end_offsets([tp],timeout_ms=10000)[tp]
        finally:c.close(autocommit=False,timeout_ms=10000)
    if a.stage=='init':
        if (LIVE/'current.json').exists():
            old,_=current();assert (old/'complete.json').exists(),'Existing unfinished run: preserve it, do not initialize again'
        run=uuid.uuid4().hex;folder=LIVE/run;folder.mkdir(parents=True,exist_ok=False)
        cfg=dict(run_id=run,policy=policy,policy_sha256=hash_,planned=len(items),topic=TOPIC,partition=PARTITION,start_offset=offset(),created_at_utc=now())
        atomic(folder/'config.json',cfg);atomic(LIVE/'current.json',{'run_id':run});print('Live run:',run,'| starting offset:',cfg['start_offset'],'| planned:',len(items));print('===== LIVE INIT: PASS =====');return
    folder,cfg=current();validate_config(cfg,items,policy,hash_)
    assert (folder/'ready.json').exists(),'Start Spark and wait for LIVE STREAM READY'
    assert not (folder/'publish_started.json').exists(),'Publication already attempted; do not republish'
    assert offset()==cfg['start_offset'],'Another producer changed partition 0; stop'
    atomic(folder/'publish_started.json',{'started_at_utc':now()}); receipts=[];producer=None;start=time.monotonic()
    try:
        producer=KafkaProducer(bootstrap_servers=['127.0.0.1:9092'],bootstrap_timeout_ms=10000,max_block_ms=15000,request_timeout_ms=10000,acks='all')
        start=time.monotonic()
        with (folder/'receipts.jsonl').open('x',encoding='utf-8') as log:
            for i,item in enumerate(items):
                delay=start+i/5-time.monotonic()
                if delay>0:time.sleep(delay)
                e=make_event(item,cfg['run_id'],now()); raw=encode(e); key=e['order_id'].encode()
                errors,_=classify_payload(raw,key,cfg['run_id'],domains);assert not errors,errors
                meta=producer.send(TOPIC,partition=PARTITION,key=key,value=raw).get(timeout=20)
                assert meta.partition==PARTITION and meta.offset==cfg['start_offset']+i
                r=dict(offset=meta.offset,payload_sha256=digest(raw),event_id=e['event_id'],producer_timestamp_utc=e['producer_timestamp_utc'],acknowledged_at_utc=now());receipts.append(r);log.write(json.dumps(r)+'\n');log.flush()
                if (i+1)%50==0 or i+1==len(items):print(f'Acknowledged {i+1}/{len(items)}',flush=True)
        producer.flush(timeout=20)
    finally:
        if producer is not None:producer.close(timeout=10)
    assert len(receipts)==len(items)
    atomic(folder/'publisher.json',dict(overall_status='PASS',run_id=cfg['run_id'],acknowledged=len(receipts),elapsed_seconds=time.monotonic()-start,receipts_sha256=sha(folder/'receipts.jsonl')))
    print('===== LIVE PUBLICATION: PASS =====')
if __name__=='__main__':main()
