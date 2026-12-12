"""Actual Kafka Bronze controlled stop/restart, then streaming Silver and Gold."""
import argparse, shutil, time, json, statistics, base64
from datetime import datetime, timezone
from collections import Counter
from pyspark.sql import SparkSession
from streaming_pipeline import verify_environment, build_bronze_stream, export_snapshot, local_file
from silver_pipeline import run_layers, write_quarantine
from gold_pipeline import run_stage, check_restart, add_file, control, read_gold
from gold_reference import result_map, window_start
from scenario_contract import *


def committed(checkpoint):
    ids=sorted(int(p.name) for p in (checkpoint/'commits').iterdir() if p.name.isdigit())
    assert ids
    lines=(checkpoint/'offsets'/str(ids[-1])).read_text(encoding='utf-8').splitlines()
    assert len(lines)==3 and lines[0]=='v1'
    return ids,json.loads(lines[2])


def verify_bronze(frame, receipts, plan,run):
    by={(r['partition'],r['offset']):r for r in receipts}
    items={r['source_row_number']:r for r in plan}; seen=set(); delays=[]
    for row in frame.toLocalIterator():
        pos=(row['partition'],row['offset']); assert pos not in seen and pos in by;seen.add(pos)
        r=by[pos]; raw=bytes(row['raw_value']);key=bytes(row['message_key']).decode('utf-8')
        assert digest(raw)==row['payload_sha256']==r['payload_sha256'],pos
        assert key==r['key'] and row['topic']=='sales-events' and raw.decode()==row['raw_json']
        assert row['ingested_at_utc'] is not None and row['kafka_timestamp'] is not None
        if r['kind'] in ('business','duplicate'):
            e=json.loads(raw); assert business_equal(e,items[r['source_row_number']],run),pos
            if r['kind']=='business':
                t=datetime.fromisoformat(e['producer_timestamp_utc'])
                ing=row['ingested_at_utc'].replace(tzinfo=timezone.utc)
                delays.append((ing-t).total_seconds())
        elif r['kind']=='malformed': assert raw==b'{broken-json'
        else: assert r['kind']=='invalid_quantity' and json.loads(raw)['quantity'] is True
    assert seen==set(by)
    return delays


def bronze(spark, stage, run, folder, native, plan, manifest):
    out=native/'bronze'; ckp=native/'checkpoints/bronze'; dest=folder/f'bronze_{stage}.json'
    assert not dest.exists()
    p1=read(folder/'publish_1.json'); assert p1['overall_status']=='PASS' and p1['run_id']==run
    assert p1['plan_sha256']==manifest['replay_plan_sha256'] and p1['policy_sha256']==manifest['policy_freeze_sha256']
    assert len(p1['receipts'])==FIRST
    if stage==1:
        assert not native.exists(); native.mkdir(parents=True)
        receipts=p1['receipts']; expected_count=FIRST
    else:
        first=read(folder/'bronze_1.json'); assert first['overall_status']=='PASS' and first['run_id']==run
        ps,receipts=get_receipts(folder)
        assert all(p['run_id']==run and p['plan_sha256']==manifest['replay_plan_sha256'] and p['policy_sha256']==manifest['policy_freeze_sha256'] for p in ps)
        expected_count=len(receipts)-FIRST
        ids,end=committed(ckp); assert ids==first['commits'] and end==first['ending_offsets_exclusive']
    start,end=bounds(receipts)
    stream=build_bronze_stream(spark,start,1000)
    writer=(stream.writeStream.format('parquet').outputMode('append').option('path',str(out))
            .option('checkpointLocation',str(ckp)).queryName('project15_scenario_bronze'))
    timer=time.monotonic()
    q=(writer.trigger(processingTime='5 seconds') if stage==1 else writer.trigger(availableNow=True)).start()
    try:
        if stage==1:
            # Controlled stop only after all available records have committed.
            q.processAllAvailable(); q.stop(); assert not q.isActive
        else: assert q.awaitTermination(600) and not q.isActive
        progress=[json.loads(p.json) for p in q.recentProgress]
        elapsed=time.monotonic()-timer
        assert sum(p['numInputRows'] for p in progress)==expected_count
        ids,actual_end=committed(ckp); assert actual_end==end
        if stage==2:
            assert str(q.id)==first['query_id'] and str(q.runId)!=first['query_run_id']
            assert max(ids)>max(first['commits'])
        delays=verify_bronze(spark.read.parquet(str(out)),receipts,plan,run)
        assert len(delays)==(FIRST if stage==1 else len(plan))
        result=dict(overall_status='PASS',run_id=run,stage=stage,query_id=str(q.id),query_run_id=str(q.runId),input_rows=expected_count,committed_rows=len(receipts),starting_offsets=start,ending_offsets_exclusive=end,commits=ids,progress=progress,elapsed_seconds=elapsed,mode='controlled stop after catch-up' if stage==1 else 'availableNow checkpoint restart',producer_to_bronze_seconds=dict(min=min(delays),median=statistics.median(delays),max=max(delays),negative_count=sum(d<0 for d in delays)),latency_note='Includes deliberate broker backlog and restart pause; not live processing latency')
        save(dest,result)
        print('Stage:',stage,'| new rows:',expected_count,'| cumulative:',len(receipts),'| query:',q.id,'| execution:',q.runId,'| commits:',ids,flush=True)
        print('===== SCENARIO BRONZE: PASS =====')
    finally:
        if q.isActive:q.stop()


def finish(spark,run,folder,native,plan,groups,ref,manifest):
    a=read(folder/'bronze_1.json'); b=read(folder/'bronze_2.json'); ps,receipts=get_receipts(folder)
    assert a['overall_status']==b['overall_status']=='PASS' and a['query_id']==b['query_id'] and a['query_run_id']!=b['query_run_id']
    assert a['input_rows']+b['input_rows']==len(receipts) and b['committed_rows']==len(receipts)
    assert committed(native/'checkpoints/bronze')==(b['commits'],b['ending_offsets_exclusive'])
    snapshots={k:ROOT/'lakehouse'/k/run for k in ('bronze','silver','gold')}
    work=native/'scenario_silver'; gw=native/'scenario_gold'; quarantine=ROOT/'lakehouse/quarantine'/run/'records.jsonl'; dest=folder/'scenario_pipeline.json'
    assert not any(p.exists() for p in [*snapshots.values(),work,gw,quarantine,dest])
    bf=spark.read.parquet(str(native/'bronze')); verify_bronze(bf,receipts,plan,run)
    bs=export_snapshot(bf,snapshots['bronze'])
    domains=read(ROOT/'output/dataset_freeze_manifest.json')['allowed_domains']
    sf,rows,invalid,stats=run_layers(spark,native/'bronze',run,domains,work,'scenario')
    assert (stats['input_rows'],stats['silver_rows'],stats['duplicate_rows'],stats['invalid_rows'])==(14937,14934,1,2)
    by={(r['partition'],r['offset']):r for r in receipts}; items={r['source_row_number']:r for r in plan}
    reasons={'malformed':['INVALID_JSON'],'invalid_quantity':['INVALID_INTEGER:quantity']}
    assert {by[(r['partition'],r['offset'])]['kind']:r['reasons'] for r in invalid}==reasons
    for r in rows:
        event={k:r[k] for k in EVENT_COLUMNS}; assert business_equal(event,items[event['source_row_number']],run)
    assert {r['source_row_number'] for r in rows}==set(items)
    require(aggregate([dict(event_time=r['event_time'],region=r['region'],quantity=r['quantity'],payment_status=r['payment_status'],order_value_paise=r['order_value_paise']) for r in rows])==groups,'Silver exact window reference')
    ss=export_snapshot(sf,snapshots['silver']); qhash=write_quarantine(quarantine,invalid)
    (gw/'input').mkdir(parents=True)
    for uri in sf.inputFiles():
        p=local_file(uri); target=gw/'input'/p.name;shutil.copyfile(p,target);assert sha(target)==sha(p)
    g1=run_stage(spark,gw,'scenario_initial')
    end=max(k[0] for k in groups)+300+120+60
    add_file(spark,gw,'flush',[control(end)]);g2=run_stage(spark,gw,'scenario_flush')
    check_restart([g1,g2],[14934,1]);assert sum(s['watermark_dropped_state_rows'] for s in (g1,g2))==0
    gf,gr=read_gold(spark,gw);assert result_map(gr)==groups
    require(totals(groups)==totals(groups,'REGIONS')==ref['reference_kpis'],'Gold exact overall and regional totals')
    gs=export_snapshot(gf,snapshots['gold'])
    report=dict(overall_status='PASS',run_id=run,source_sha256=SOURCE_HASH,policy_sha256=manifest['policy_freeze_sha256'],plan_sha256=manifest['replay_plan_sha256'],bronze_reports_sha256={str(i):sha(folder/f'bronze_{i}.json') for i in (1,2)},publish_reports_sha256={str(i):sha(folder/f'publish_{i}.json') for i in (1,2)},bronze_rows=len(receipts),silver_stats=stats,gold_stages=[g1,g2],gold_rows=len(gr),metrics=totals(groups),quarantine_path=quarantine.relative_to(ROOT).as_posix(),quarantine_sha256=qhash,snapshots={k:dict(path=snapshots[k].relative_to(ROOT).as_posix(),files=v) for k,v in [('bronze',bs),('silver',ss),('gold',gs)]},completed_at_utc=utc_now())
    save(dest,report)
    print('Bronze:',len(receipts),'Silver:',len(rows),'Duplicates:',stats['duplicate_rows'],'Invalid:',len(invalid),'Gold:',len(gr));print('Metrics:',report['metrics']);print('===== SCENARIO MEDALLION: PASS =====')


def main():
    p=argparse.ArgumentParser();p.add_argument('--stage',choices=['1','2','finish'],required=True);a=p.parse_args()
    verify_environment();f,m,ref,plan,groups=load_contract();run,folder=current();native=Path('/stream-state/business')/run
    spark=SparkSession.builder.appName('Project15Scenario').getOrCreate();spark.sparkContext.setLogLevel('WARN')
    try:
        assert spark.version=='4.0.4' and spark.conf.get('spark.sql.session.timeZone')=='UTC'
        if a.stage=='finish':finish(spark,run,folder,native,plan,groups,ref,m)
        else:bronze(spark,int(a.stage),run,folder,native,plan,m)
    finally:spark.stop()
if __name__=='__main__':main()
