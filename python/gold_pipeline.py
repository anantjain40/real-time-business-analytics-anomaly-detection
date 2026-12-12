"""Checkpointed event-time Gold aggregation, with isolated watermark test."""
import argparse
import json
import re
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T
from streaming_pipeline import verify_environment, export_snapshot, read_json, save_json, sha256, utc_now, local_file
from gold_reference import METRICS, aggregate, result_map, totals, source_rows, fixture_rows, expected_fixture, epoch, window_start

ROOT=Path(__file__).resolve().parents[1]
REPORTS=ROOT/'output/reports'
DEFAULT_RUN='df7d725150a94194a26ecd57c4e85771'
SCHEMA=T.StructType([T.StructField('event_id',T.StringType()),T.StructField('event_time',T.TimestampType()),
    T.StructField('region',T.StringType()),T.StructField('payment_status',T.StringType()),
    T.StructField('quantity',T.LongType()),T.StructField('order_value_paise',T.LongType())])
CONTROL='__GOLD_CONTROL__'


def require(ok,message):
    if not ok: raise AssertionError(message)
    print(message+' | PASS',flush=True)


def add_file(spark,work,name,rows):
    # Stage outside the streaming input directory; publish only the complete file.
    tmp=work/('stage_'+name)
    data=[{**r,'event_time':datetime.fromtimestamp(epoch(r['event_time']),timezone.utc)} for r in rows]
    spark.createDataFrame(data,schema=SCHEMA).coalesce(1).write.mode('error').parquet(str(tmp))
    files=list(tmp.glob('*.parquet')); assert len(files)==1
    target=work/'input'/(name+'.parquet'); assert not target.exists()
    files[0].rename(target)


def control(t):
    return dict(event_id=CONTROL,event_time=datetime.fromtimestamp(t,timezone.utc),region='__control__',
                payment_status='Successful',quantity=0,order_value_paise=0)


def run_stage(spark,work,label):
    incoming=spark.readStream.schema(SCHEMA).parquet(str(work/'input'))
    scoped=incoming.withColumn('scope',F.explode(F.when(F.col('event_id')==CONTROL,F.array(F.lit('__control__'))).otherwise(F.array(F.lit('ALL'),F.col('region')))))
    success=F.col('payment_status')=='Successful'
    failure=F.col('payment_status')=='Failed'
    gold=(scoped.withWatermark('event_time','2 minutes').groupBy(F.window('event_time','5 minutes'),'scope')
          .agg(F.count('*').alias('valid_orders'),F.sum(F.when(success,1).otherwise(0)).alias('successful_orders'),
               F.sum(F.when(failure,1).otherwise(0)).alias('failed_orders'),F.sum('quantity').alias('ordered_quantity'),
               F.sum('order_value_paise').alias('total_order_value_paise'),
               F.sum(F.when(success,F.col('order_value_paise')).otherwise(0)).alias('successful_value_paise'),
               F.sum(F.when(failure,F.col('order_value_paise')).otherwise(0)).alias('failed_value_paise'))
          .select(F.col('window.start').alias('window_start'),F.col('window.end').alias('window_end'),'scope',*METRICS))
    checkpoint=work/'checkpoint'
    started=time.monotonic()
    q=(gold.writeStream.format('parquet').outputMode('append').option('path',str(work/'gold'))
       .option('checkpointLocation',str(checkpoint)).queryName('project15_gold_'+label).trigger(availableNow=True).start())
    try:
        require(q.awaitTermination(180),label+' terminated')
        progress=[json.loads(p.json) for p in q.recentProgress]
        commits=sorted(int(p.name) for p in (checkpoint/'commits').iterdir() if p.name.isdigit())
        require(bool(progress and commits),label+' checkpoint and progress')
        report=dict(label=label,query_id=str(q.id),query_run_id=str(q.runId),progress=progress,commits=commits,
                    input_rows=sum(p['numInputRows'] for p in progress),elapsed_seconds=time.monotonic()-started,
                    watermark_dropped_state_rows=sum(int(op.get('numRowsDroppedByWatermark',0)) for p in progress for op in p.get('stateOperators',[])))
        # Save each completed execution before proceeding to the next stage.
        save_json(work/(label+'.json'),report)
        print(label, 'input:',report['input_rows'],'dropped state rows:',report['watermark_dropped_state_rows'],flush=True)
        return report
    finally:
        if q.isActive: q.stop()


def check_restart(stages,counts):
    require([s['input_rows'] for s in stages]==counts,'Stage input population reconciliation')
    require(len({s['query_id'] for s in stages})==1 and len({s['query_run_id'] for s in stages})==len(stages),'Same query ID / distinct execution IDs')
    require(all(set(a['commits']) < set(b['commits']) for a,b in zip(stages,stages[1:])),'Checkpoint commits advance across restarts')


def read_gold(spark,work):
    frame=spark.read.parquet(str(work/'gold'))
    rows=[r.asDict() for r in frame.collect()]
    return frame,rows


def main():
    p=argparse.ArgumentParser();p.add_argument('--run-id',default=DEFAULT_RUN);run=p.parse_args().run_id
    assert re.fullmatch(r'[a-f0-9]{32}',run)
    verify_environment()
    sp=REPORTS/f'silver_{run}.json'; qa_path=REPORTS/'silver_independent_qa.json'
    silver=read_json(sp); qa=read_json(qa_path)
    require(silver['overall_status']==qa['overall_status']=='PASS' and silver['run_id']==qa['run_id']==run and qa['silver_report_sha256']==sha256(sp),'Verified Silver report identity')
    producer=read_json(ROOT/'output/replays'/run/'producer_manifest.json')
    source=ROOT/'data/sales_transactions.csv'
    require(producer['run_id']==run and producer['source_sha256']==silver['source_sha256']==sha256(source),'Source and replay identity')
    reference=source_rows(source,producer['first_source_row'],producer['last_source_row'])
    expected=aggregate(reference)
    require(len(reference)==100 and all(totals(expected)[k]==v for k,v in silver['metrics'].items()),'Reference and Silver KPI reconciliation')
    work=Path('/stream-state/business')/run/'gold_processing'
    fixture=work/'fixture'; business=work/'business'
    snapshot=ROOT/'lakehouse/gold'/run; report_path=REPORTS/f'gold_{run}.json'
    require(not any(p.exists() for p in (work,snapshot,report_path)),'Fresh Gold destinations')
    spark=SparkSession.builder.appName('Project15Gold').getOrCreate();spark.sparkContext.setLogLevel('WARN')
    try:
        require(spark.version=='4.0.4' and spark.conf.get('spark.sql.session.timeZone')=='UTC','Spark version and UTC session')
        silver_frame=spark.read.parquet(silver['native_silver_path'])
        files=[local_file(uri) for uri in silver_frame.inputFiles()]
        require(bool(files) and {p.name:sha256(p) for p in files}==silver['snapshot_files_sha256'],'Committed Silver file fingerprints')
        # Isolated fixture: first two orders, watermark advance, late pair, final advance.
        (fixture/'input').mkdir(parents=True)
        r=fixture_rows(); base=epoch(r[0]['event_time'])-10
        add_file(spark,fixture,'initial',r[:2]); f1=run_stage(spark,fixture,'fixture_initial')
        add_file(spark,fixture,'advance',[control(base+600)]); f2=run_stage(spark,fixture,'fixture_advance')
        add_file(spark,fixture,'late_pair',r[2:]); f3=run_stage(spark,fixture,'fixture_late_pair')
        add_file(spark,fixture,'flush',[control(base+1200)]); f4=run_stage(spark,fixture,'fixture_flush')
        fs=[f1,f2,f3,f4];check_restart(fs,[2,1,2,1])
        _,fr=read_gold(spark,fixture)
        fbusiness=[r for r in fr if r['scope']!='__control__']
        require(result_map(fbusiness)==expected_fixture(),'Fixture windows: in-tolerance accepted, too-late excluded')
        require(f3['watermark_dropped_state_rows']>0,'Spark late-row state operator evidence')
        require(totals(result_map(fbusiness))['valid_orders']==3,'Fixture accepted business events: 3 of 4')
        # Copy exact committed Silver files into an isolated file-stream input.
        (business/'input').mkdir(parents=True)
        for p in files:
            target=business/'input'/p.name;shutil.copyfile(p,target);assert sha256(target)==sha256(p)
        b1=run_stage(spark,business,'business_initial')
        # Advance event time past final business window plus the delay.
        flush_epoch=max(window_start(r['event_time']) for r in reference)+300+120+60
        add_file(spark,business,'flush',[control(flush_epoch)]); b2=run_stage(spark,business,'business_flush')
        bs=[b1,b2];check_restart(bs,[100,1])
        require(sum(s['watermark_dropped_state_rows'] for s in bs)==0,'Normal replay has no watermark drops')
        frame,rows=read_gold(spark,business)
        require(all(r['scope']!='__control__' for r in rows),'No technical controls in finalized business output')
        actual=result_map(rows)
        require(actual==expected,'Every finalized window and scope matches independent source reference')
        require(totals(actual)==totals(actual,'REGIONS'),'Overall and combined regional totals reconcile')
        require(all(totals(actual)[k]==v for k,v in qa['metrics'].items()),'Gold and independent Silver KPIs reconcile')
        exported=export_snapshot(frame,snapshot)
        report=dict(project=15,phase=3,layer='gold',run_id=run,overall_status='PASS',completed_at_utc=utc_now(),
                    source_sha256=silver['source_sha256'],silver_report_sha256=sha256(sp),silver_qa_sha256=sha256(qa_path),
                    snapshot_path=snapshot.relative_to(ROOT).as_posix(),snapshot_files_sha256=exported,native_gold_path=str(business/'gold'),
                    window_seconds=300,watermark_seconds=120,business_stages=bs,fixture_stages=fs,
                    fixture_business_rows=fbusiness,fixture_accepted=3,fixture_too_late=1,fixture_control_events=2,
                    business_control_events=1,business_input_events=100,metrics=totals(actual),
                    overall_windows=sum(k[1]=='ALL' for k in actual),regional_windows=sum(k[1]!='ALL' for k in actual),
                    scope_policy='ALL and region rows overlap; never sum both scopes together',
                    fixture_scope='Isolated derived Parquet test, not Kafka replay',
                    control_policy='Explicit reserved control event advances watermark in finite demo; not included in business windows')
        save_json(report_path,report)
        print('\n===== GOLD STREAMING SUMMARY =====')
        print('Business events:',100,'| Technical controls:',1)
        print('Overall windows:',report['overall_windows'],'| Regional windows:',report['regional_windows'])
        print('Metrics:',report['metrics'])
        print('Fixture: 4 business arrivals / 3 accepted / 1 too late / 2 controls')
        print('Report:',report_path);print('===== GOLD STREAMING: PASS =====')
    finally: spark.stop()

if __name__=='__main__': main()
