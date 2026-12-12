"""Spark Kafka query, incremental bounded adapter, graceful stop after publisher drain."""
import time,json
from continuous_contract import *

def main():
    from pyspark.sql import SparkSession
    _,policy,hash_,domains=contract();by=templates();folder,cfg=current();validate_config(cfg,policy,hash_)
    assert not (folder/'ready.json').exists(),'Run already attempted; preserve evidence'
    native=Path('/stream-state/continuous_demo')/cfg['run_id'];native.mkdir(parents=True,exist_ok=False)
    spark=SparkSession.builder.appName('Project15Continuous').getOrCreate();spark.sparkContext.setLogLevel('WARN');q=None
    try:
        assert spark.version=='4.0.4' and spark.conf.get('spark.sql.session.timeZone')=='UTC'
        atomic(folder/'snapshot.json',empty(cfg))
        stream=(spark.readStream.format('kafka').option('kafka.bootstrap.servers','kafka:29092').option('assign',json.dumps({TOPIC:[PARTITION]})).option('startingOffsets',json.dumps({TOPIC:{str(PARTITION):cfg['start_offset']}})).option('maxOffsetsPerTrigger',100).option('failOnDataLoss','true').load().select('topic','partition','offset','key','value'))
        def batch(frame,batch_id):
            rows=frame.collect()
            if not rows:return
            assert all(r.topic==TOPIC and r.partition==PARTITION for r in rows)
            records=[(int(r.offset),bytes(r.key),bytes(r.value)) for r in rows]
            old=read(folder/'snapshot.json');s=advance(old,records,batch_id,cfg,by,domains)
            if s is not old:atomic(folder/'snapshot.json',s)
            print('CONTINUOUS BATCH',batch_id,'| received',s['received'],'| finalized Gold',s['finalized_gold_count'],'| alerts',s['alert_count'],flush=True)
        q=stream.writeStream.foreachBatch(batch).outputMode('append').option('checkpointLocation',str(native/'checkpoint')).trigger(processingTime='5 seconds').start()
        atomic(folder/'ready.json',dict(run_id=cfg['run_id'],query_id=str(q.id),execution_id=str(q.runId),ready_at_utc=now()))
        print('CONTINUOUS STREAM READY — arm Windows producer',flush=True)
        drain_started=None
        while True:
            if (folder/'failed.json').exists():raise RuntimeError('Producer failed; preserve evidence')
            if not q.isActive:raise RuntimeError(f'Query stopped: {q.exception()}')
            if (folder/'publisher.json').exists():
                if drain_started is None:drain_started=time.monotonic()
                p=read(folder/'publisher.json');s=read(folder/'snapshot.json')
                assert s['received']<=p['acknowledged']
                if s['received']==p['acknowledged']:
                    q.processAllAvailable();break
                if time.monotonic()-drain_started>120:raise TimeoutError('Drain timeout')
            time.sleep(1)
        q.stop();s=read(folder/'snapshot.json');assert s['received']==p['acknowledged'] and s['chain']==p['chain'] and s['metrics']==p['metrics']
        commits=sorted(int(f.name) for f in (native/'checkpoint/commits').iterdir() if f.name.isdigit())
        assert s['received']==0 or s['last_batch_id'] in commits
        atomic(folder/'complete.json',dict(overall_status='PASS',run_id=cfg['run_id'],query_id=str(q.id),execution_id=str(q.runId),received=s['received'],last_batch_id=s['last_batch_id'],commits=commits,snapshot_sha256=sha(folder/'snapshot.json'),publisher_sha256=sha(folder/'publisher.json'),completed_at_utc=now()))
        print('CONTINUOUS STREAM COMPLETE: PASS',s['received'],flush=True)
    except BaseException as exc:
        if not (folder/'failed.json').exists():atomic(folder/'failed.json',dict(component='spark',error=repr(exc),at=now()))
        raise
    finally:
        if q is not None and q.isActive:q.stop()
        spark.stop()
if __name__=='__main__':main()
