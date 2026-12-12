"""Publish a frozen scenario in two separate Kafka sessions; no source edits."""
import argparse, time, uuid, json
from pathlib import Path
from scenario_contract import *
from silver_validation import classify_payload

def main():
    from kafka import KafkaProducer
    p=argparse.ArgumentParser();p.add_argument('--stage',type=int,choices=[1,2],required=True);p.add_argument('--rate',type=int,choices=[5,10,20],default=20);a=p.parse_args()
    f,m,ref,plan,groups=load_contract()
    domains=read(ROOT/'output/dataset_freeze_manifest.json')['allowed_domains']
    if a.stage==1:
        assert not POINTER.exists(),'Existing scenario run; do not republish automatically'
        run=uuid.uuid4().hex; folder=RUNS/run;folder.mkdir(parents=True,exist_ok=False)
        save(POINTER,{'run_id':run})
        items=plan[:FIRST]
    else:
        run,folder=current(); first=read(folder/'publish_1.json'); b=read(folder/'bronze_1.json')
        assert first['overall_status']==b['overall_status']=='PASS' and b['run_id']==run and b['input_rows']==FIRST
        assert first['plan_sha256']==m['replay_plan_sha256'] and first['policy_sha256']==m['policy_freeze_sha256']
        items=plan[FIRST:]
    report=folder/f'publish_{a.stage}.json'; log=folder/f'receipts_{a.stage}.jsonl'
    assert not report.exists() and not log.exists(),'Existing publication evidence: stop, do not republish'
    expected=len(items)+(EXTRA if a.stage==2 else 0)
    save(report,dict(overall_status='RUNNING',run_id=run,stage=a.stage,planned=expected))
    producer=None; receipts=[]; started=time.monotonic(); error=None
    try:
        producer=KafkaProducer(bootstrap_servers=['127.0.0.1:9092'],bootstrap_timeout_ms=10000,max_block_ms=15000,request_timeout_ms=10000,acks='all')
        assert producer.partitions_for('sales-events')=={0,1}
        with log.open('x',encoding='utf-8') as h:
            started=time.monotonic()
            def send(raw,key,kind,source_number,expected_errors):
                errors,_=classify_payload(raw,key,run,domains)
                assert errors==expected_errors,(kind,errors)
                delay=started+len(receipts)/a.rate-time.monotonic()
                if delay>0: time.sleep(delay)
                t=time.monotonic(); meta=producer.send('sales-events',key=key,value=raw).get(timeout=20)
                r=dict(partition=meta.partition,offset=meta.offset,payload_sha256=digest(raw),key=key.decode(),kind=kind,source_row_number=source_number,ack_latency_ms=(time.monotonic()-t)*1000)
                receipts.append(r);h.write(json.dumps(r)+'\n');h.flush()
                if len(receipts)%1000==0 or len(receipts)==expected: print(f'Acknowledged {len(receipts)}/{expected}',flush=True)
            for item in items:
                event=make_event(item,run,utc_now()); send(encode(event),event['order_id'].encode(),'business',item['source_row_number'],[])
            if a.stage==2:
                # Same semantic business event, different production timestamp; identical business fields.
                item=plan[0]; event=make_event(item,run,utc_now()); key=event['order_id'].encode()
                send(encode(event),key,'duplicate',item['source_row_number'],[])
                send(b'{broken-json',key,'malformed',None,['INVALID_JSON'])
                send(encode(dict(event,quantity=True)),key,'invalid_quantity',item['source_row_number'],['INVALID_INTEGER:quantity'])
            producer.flush(timeout=20)
        assert len(receipts)==expected
        bounds(receipts)
    except BaseException as e:
        error=repr(e);raise
    finally:
        elapsed=time.monotonic()-started
        if producer is not None:
            try: producer.close(timeout=10)
            except Exception as e: error=error or repr(e)
        result=dict(overall_status='PASS' if error is None and len(receipts)==expected else 'FAIL',run_id=run,stage=a.stage,planned=expected,acknowledged=len(receipts),receipts=receipts,plan_sha256=m['replay_plan_sha256'],policy_sha256=m['policy_freeze_sha256'],target_rate=a.rate,elapsed_seconds=elapsed,effective_ack_rate=len(receipts)/elapsed if elapsed else None,error=error)
        save(report,result)
    assert result['overall_status']=='PASS'
    print('Run ID:',run,'| Stage:',a.stage,'| Acknowledged:',len(receipts),'| seconds:',round(elapsed,3),'| effective rate:',round(result['effective_ack_rate'],3))
    print('===== SCENARIO PUBLISH: PASS =====')
if __name__=='__main__':main()
