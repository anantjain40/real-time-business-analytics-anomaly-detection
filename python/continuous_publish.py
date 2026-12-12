"""Windows producer: arm, wait for UI start, publish until UI stop or safety cap."""
import argparse,time,uuid
from continuous_contract import *
from launcher_support import publication_gate

def main():
    from kafka import KafkaConsumer,KafkaProducer,TopicPartition
    p=argparse.ArgumentParser();p.add_argument('--stage',choices=['init','publish'],required=True);a=p.parse_args()
    _,policy,hash_,domains=contract();by=templates();tp=TopicPartition(TOPIC,PARTITION)
    def offset():
        c=KafkaConsumer(bootstrap_servers=['127.0.0.1:9092'],group_id=None,enable_auto_commit=False,request_timeout_ms=60000)
        try:return c.end_offsets([tp],timeout_ms=10000)[tp]
        finally:c.close(autocommit=False,timeout_ms=10000)
    if a.stage=='init':
        if (BASE/'current.json').exists():
            prior,_=current();assert (prior/'complete.json').exists(),'Previous run unfinished; preserve evidence'
        run=uuid.uuid4().hex;folder=BASE/run;folder.mkdir(parents=True,exist_ok=False)
        cfg=dict(run_id=run,policy=policy,policy_sha256=hash_,topic=TOPIC,partition=PARTITION,start_offset=offset(),event_start=epoch(now())//300*300,rate=RATE,limit=LIMIT,keep=KEEP)
        atomic(folder/'config.json',cfg);atomic(BASE/'current.json',{'run_id':run});print('CONTINUOUS INIT: PASS',run,flush=True);return
    folder,cfg=current();validate_config(cfg,policy,hash_)
    assert (folder/'ready.json').exists(),'Start Spark first'
    # Exclusive claim: no concurrent or repeated producer for this run.
    with (folder/'producer.lock').open('x'):pass
    n=0;h=ZERO;metrics=dict.fromkeys(METRICS,0);producer=None;started=None
    try:
        assert offset()==cfg['start_offset'],'Another producer changed the partition'
        producer=KafkaProducer(bootstrap_servers=['127.0.0.1:9092'],bootstrap_timeout_ms=10000,max_block_ms=15000,request_timeout_ms=10000,acks='all')
        atomic(folder/'armed.json',{'armed_at_utc':now()});print('PRODUCER ARMED — click Start in Continuous Live',flush=True)
        while not (folder/'start.json').exists() and not (folder/'stop.json').exists():
            if (folder/'failed.json').exists():raise RuntimeError('Spark failed')
            time.sleep(.25)
        started=time.monotonic()
        while n<LIMIT and publication_gate(folder,n):
            begin=time.monotonic();e=event_at(n,cfg,by,now());raw=encode(e);key=e['order_id'].encode()
            err,row=classify_payload(raw,key,cfg['run_id'],domains);assert not err,err
            meta=producer.send(TOPIC,partition=PARTITION,key=key,value=raw).get(timeout=20)
            assert meta.partition==PARTITION and meta.offset==cfg['start_offset']+n
            h=chain(h,meta.offset,raw)
            for k,v in totals(aggregate([row])).items():metrics[k]+=v
            n+=1
            if n%25==0:print('Acknowledged',n,flush=True)
            time.sleep(max(0,1/RATE-(time.monotonic()-begin)))
        producer.flush(timeout=20)
        atomic(folder/'publisher.json',dict(overall_status='PASS',run_id=cfg['run_id'],acknowledged=n,chain=h,metrics=metrics,elapsed_seconds=time.monotonic()-started,stop_reason='ID_SAFETY_CAP' if n==LIMIT else 'STOP_REQUEST',completed_at_utc=now()))
        print('CONTINUOUS PUBLICATION: PASS',n,flush=True)
    except BaseException as exc:
        atomic(folder/'failed.json',dict(component='producer',error=repr(exc),acknowledged=n,at=now()));raise
    finally:
        if producer is not None:producer.close(timeout=10)
if __name__=='__main__':main()
