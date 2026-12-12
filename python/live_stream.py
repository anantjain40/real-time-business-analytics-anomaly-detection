"""Real Kafka Structured Streaming with a bounded foreachBatch live adapter."""
import time,base64,json
from live_contract import *

def main():
    from pyspark.sql import SparkSession
    items,policy,hash_,domains=contract();folder,cfg=current();validate_config(cfg,items,policy,hash_)
    assert not (folder/'ready.json').exists(),'Existing streaming execution: stop; do not overwrite evidence'
    native=Path('/stream-state/live_demo')/cfg['run_id'];native.mkdir(parents=True,exist_ok=False)
    spark=SparkSession.builder.appName('Project15Live').getOrCreate();spark.sparkContext.setLogLevel('WARN');q=None
    try:
        assert spark.version=='4.0.4' and spark.conf.get('spark.sql.session.timeZone')=='UTC'
        stream=(spark.readStream.format('kafka').option('kafka.bootstrap.servers','kafka:29092').option('assign',json.dumps({TOPIC:[PARTITION]})).option('startingOffsets',json.dumps({TOPIC:{str(PARTITION):cfg['start_offset']}})).option('maxOffsetsPerTrigger',100).option('failOnDataLoss','true').load().select('topic','partition','offset','key','value','timestamp'))
        def batch(frame,batch_id):
            collected=frame.collect();stamp=now(); records=[]
            for r in collected:
                raw=bytes(r.value);key=bytes(r.key)
                records.append(dict(topic=r.topic,partition=r.partition,offset=r.offset,raw_b64=base64.b64encode(raw).decode(),key_b64=base64.b64encode(key).decode(),payload_sha256=digest(raw),kafka_timestamp_utc=r.timestamp.isoformat(),collected_at_utc=stamp))
            snap=persist(folder,cfg,items,domains,batch_id,records)
            if snap: print('LIVE BATCH',batch_id,'| received',snap['received'],'| finalized Gold',len(snap['gold']),'| alerts',len(snap['alerts']),flush=True)
        q=(stream.writeStream.foreachBatch(batch).outputMode('append').option('checkpointLocation',str(native/'checkpoint')).trigger(processingTime='5 seconds').start())
        atomic(folder/'ready.json',dict(run_id=cfg['run_id'],query_id=str(q.id),execution_id=str(q.runId),ready_at_utc=now()))
        print('===== LIVE STREAM READY — START WINDOWS PUBLISHER =====',flush=True)
        deadline=time.monotonic()+420
        while time.monotonic()<deadline:
            if not q.isActive:raise RuntimeError(f'Live query stopped: {q.exception()}')
            if (folder/'publisher.json').exists() and (folder/'snapshot.json').exists():
                snap=read(folder/'snapshot.json')
                if snap['received']==len(items):
                    q.processAllAvailable();break
            time.sleep(1)
        else:raise TimeoutError('Live run did not complete; preserve evidence')
        q.stop();assert not q.isActive
        commits=sorted(int(p.name) for p in (native/'checkpoint/commits').iterdir() if p.name.isdigit());assert commits
        progress=[json.loads(p.json) for p in q.recentProgress]
        snap=read(folder/'snapshot.json'); assert snap['received']==len(items)
        atomic(folder/'complete.json',dict(overall_status='PASS',run_id=cfg['run_id'],query_id=str(q.id),execution_id=str(q.runId),commits=commits,progress=progress,completed_at_utc=now(),snapshot_sha256=sha(folder/'snapshot.json')))
        print('===== LIVE STREAM COMPLETE: PASS =====',flush=True)
    finally:
        if q is not None and q.isActive:q.stop()
        spark.stop()
if __name__=='__main__':main()
