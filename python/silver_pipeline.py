"""Two checkpointed Silver stages, with isolated reliability fixtures."""
import argparse
import base64
import hashlib
import json
import re
import time
from collections import Counter
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T
from streaming_pipeline import verify_environment, export_snapshot, read_json, save_json, sha256, utc_now, local_file
from silver_validation import EVENT_COLUMNS, MONEY, classify_payload

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / 'output/reports'
DEFAULT_RUN = 'df7d725150a94194a26ecd57c4e85771'


def require(condition, message):
    if not condition:
        raise AssertionError(message)
    print(message + ' | PASS', flush=True)


def write_stream(frame, path, checkpoint, name):
    assert frame.isStreaming
    assert not path.exists() and not checkpoint.exists()
    started = time.monotonic()
    q = (frame.writeStream.format('parquet').outputMode('append')
         .option('checkpointLocation', str(checkpoint)).option('path', str(path))
         .queryName(name).trigger(availableNow=True).start())
    try:
        assert q.awaitTermination(180), f'{name} timeout'
        progress = [json.loads(p.json) for p in q.recentProgress]
        commits = sorted(int(p.name) for p in (checkpoint/'commits').iterdir() if p.name.isdigit())
        require(bool(progress and commits), name + ' checkpoint and progress')
        return {'query_id':str(q.id),'query_run_id':str(q.runId),'progress':progress,
                'commits':commits,'elapsed_seconds':time.monotonic()-started,
                'input_rows':sum(p['numInputRows'] for p in progress)}
    finally:
        if q.isActive:
            q.stop()


def classify_stream(spark, source, schema, run_id, domains, target, checkpoint, name):
    event_schema = T.StructType([
        T.StructField(k, T.LongType() if k in ('quantity','source_row_number') else T.StringType())
        for k in EVENT_COLUMNS
    ] + [T.StructField('event_time',T.TimestampType()), T.StructField('producer_time_utc',T.TimestampType())]
      + [T.StructField(k,T.LongType()) for k in MONEY.values()])
    out_schema = T.StructType([T.StructField('errors',T.ArrayType(T.StringType())),T.StructField('event',event_schema)])
    validator = F.udf(lambda raw,key: classify_payload(raw,key,run_id,domains), out_schema)
    incoming = spark.readStream.schema(schema).parquet(str(source))
    classified = incoming.withColumn('validation',validator('raw_value','message_key'))
    return write_stream(classified,target,checkpoint,name)


def dedup_stream(spark, classified_path, schema, target, checkpoint, name):
    stream = spark.readStream.schema(schema).parquet(str(classified_path))
    valid = (stream.filter(F.size('validation.errors') == 0)
             .select('topic','partition','offset','kafka_timestamp','ingested_at_utc','payload_sha256','validation.event.*'))
    # Finite replay scope: retain keys until this run ends. Gold owns late-event policy.
    unique = valid.dropDuplicates(['replay_run_id','event_id'])
    return write_stream(unique,target,checkpoint,name)


def position(r):
    return (r['partition'], r['offset'])


def quarantine_rows(records):
    return [{'topic':r['topic'],'partition':r['partition'],'offset':r['offset'],
             'raw_payload_base64':(base64.b64encode(bytes(r['raw_value'])).decode('ascii') if r['raw_value'] is not None else None),
             'payload_sha256':r['payload_sha256'],'kafka_timestamp':str(r['kafka_timestamp']),
             'ingested_at_utc':str(r['ingested_at_utc']),'reasons':list(r['validation']['errors'])}
            for r in records if r['validation']['errors']]


def write_quarantine(path, records):
    path.parent.mkdir(parents=True,exist_ok=True)
    assert not path.exists()
    tmp = path.with_suffix('.tmp')
    with tmp.open('x',encoding='utf-8') as h:
        for r in records:
            h.write(json.dumps(r,sort_keys=True)+'\n')
    tmp.rename(path)
    return sha256(path)


def run_layers(spark, source, run_id, domains, native, label):
    classified = native/'classified'
    silver = native/'silver'
    ckp = native/'checkpoints'
    input_frame = spark.read.parquet(str(source))
    v = classify_stream(spark,source,input_frame.schema,run_id,domains,classified,ckp/'validation',label+'_validate')
    classified_frame = spark.read.parquet(str(classified))
    d = dedup_stream(spark,classified,classified_frame.schema,silver,ckp/'silver',label+'_dedup')
    output_frame = spark.read.parquet(str(silver))
    incoming = input_frame.collect()
    classified_rows = classified_frame.collect()
    output = output_frame.collect()
    require(v['input_rows']==d['input_rows']==len(incoming)==len(classified_rows),label+' streaming input accounting')
    original = {position(r):r['payload_sha256'] for r in incoming}
    require(len(original)==len(incoming) and original=={position(r):r['payload_sha256'] for r in classified_rows},label+' classified position and payload preservation')
    valid_rows = [r for r in classified_rows if not r['validation']['errors']]
    invalid = quarantine_rows(classified_rows)
    valid_keys = {(r['validation']['event']['replay_run_id'],r['validation']['event']['event_id']) for r in valid_rows}
    out_keys = {(r['replay_run_id'],r['event_id']) for r in output}
    require(len(output)==len(out_keys) and out_keys==valid_keys,label+' stateful deduplication')
    require(bool([op for p in d['progress'] for op in p.get('stateOperators',[])]),label+' state operator evidence')
    duplicate_count = len(valid_rows)-len(output)
    require(len(incoming)==len(output)+duplicate_count+len(invalid),label+' full accounting')
    return output_frame,output,invalid,{'validation':v,'deduplication':d,'input_rows':len(incoming),
        'valid_before_dedup':len(valid_rows),'invalid_rows':len(invalid),'duplicate_rows':duplicate_count,'silver_rows':len(output)}


def fixture(spark, source_frame, root):
    originals = source_frame.orderBy('partition','offset').collect()[:2]
    first,second = [r.asDict(recursive=True) for r in originals]
    event = json.loads(bytes(first['raw_value']))
    variants = [b'{broken-json',
        json.dumps({k:v for k,v in event.items() if k!='customer_id'}).encode(),
        json.dumps({**event,'quantity':True}).encode(),
        json.dumps({**event,'order_value_inr':'0.01'}).encode(),
        json.dumps({**event,'region':'Atlantis'}).encode(),
        json.dumps({**event,'unit_price_inr':123.45}).encode()]
    rows = []
    for i,(template,raw) in enumerate([(first,bytes(first['raw_value'])),(second,bytes(second['raw_value'])),(first,bytes(first['raw_value']))]+[(first,v) for v in variants]):
        rows.append({**template,'partition':0,'offset':i,'raw_value':raw,
                     'raw_json':raw.decode('utf-8'),'payload_sha256':hashlib.sha256(raw).hexdigest()})
    # Synthetic offsets are isolated in the fixture; no Kafka messages are sent.
    spark.createDataFrame(rows,schema=source_frame.schema).coalesce(1).write.mode('error').parquet(str(root))
    return {3:'INVALID_JSON',4:'MISSING_FIELD:customer_id',5:'INVALID_INTEGER:quantity',6:'ORDER_VALUE_MISMATCH',7:'INVALID_DOMAIN:region',8:'INVALID_STRING:unit_price_inr'}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--run-id',default=DEFAULT_RUN)
    args = parser.parse_args()
    run = args.run_id
    assert re.fullmatch(r'[a-f0-9]{32}',run)
    verify_environment()
    bronze_path = REPORTS/f'bronze_{run}.json'
    bronze = read_json(bronze_path)
    independent = read_json(REPORTS/'bronze_independent_qa.json')
    freeze = read_json(ROOT/'output/dataset_freeze_manifest.json')
    require(bronze['overall_status']==independent['overall_status']=='PASS' and independent['run_id']==run and independent['bronze_report_sha256']==sha256(bronze_path),'Verified Bronze report identity')
    require(bronze['source_sha256']==freeze['source_sha256'] and freeze['overall_status']=='PASS','Frozen source identity')
    native = Path('/stream-state/business')/run
    source = native/'bronze'
    assert source.is_dir()
    work = native/'silver_processing'
    fixture_work = work/'fixture'
    snapshot = ROOT/'lakehouse/silver'/run
    quarantine = ROOT/'lakehouse/quarantine'/run/'records.jsonl'
    fixture_quarantine = REPORTS/f'silver_fixture_quarantine_{run}.jsonl'
    report_path = REPORTS/f'silver_{run}.json'
    require(not any(p.exists() for p in (work,snapshot,quarantine,fixture_quarantine,report_path)),'Fresh isolated Silver destinations')
    spark = SparkSession.builder.appName('Project15Silver').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    try:
        require(spark.version=='4.0.4' and spark.conf.get('spark.sql.session.timeZone')=='UTC','Spark version and UTC session')
        source_frame = spark.read.parquet(str(source))
        # Verify native committed files against the already validated Windows export.
        native_files = [local_file(uri) for uri in source_frame.inputFiles()]
        require(len(native_files)==len(bronze['snapshot_files_sha256']) and {p.name:sha256(p) for p in native_files}==bronze['snapshot_files_sha256'],'Native Bronze files and fingerprints')
        # Exercise the same code on controlled fixtures before processing the business snapshot.
        fixture_source = fixture_work/'input'
        expected_reasons = fixture(spark,source_frame,fixture_source)
        _,frows,finvalid,fstats = run_layers(spark,fixture_source,run,freeze['allowed_domains'],fixture_work,'fixture')
        require((fstats['input_rows'],fstats['silver_rows'],fstats['duplicate_rows'],fstats['invalid_rows'])==(9,2,1,6),'Fixture counts: 9 = 2 unique + 1 duplicate + 6 invalid')
        require(set(expected_reasons)=={r['offset'] for r in finvalid} and all(expected_reasons[r['offset']] in r['reasons'] for r in finvalid),'Fixture exact quarantine reasons')
        frame,rows,invalid,stats = run_layers(spark,source,run,freeze['allowed_domains'],work,'business')
        require((stats['input_rows'],stats['silver_rows'],stats['duplicate_rows'],stats['invalid_rows'])==(100,100,0,0),'Normal Silver accounting')
        successes = [r for r in rows if r['payment_status']=='Successful']
        failures = [r for r in rows if r['payment_status']=='Failed']
        metrics = {'valid_orders':len(rows),'successful_orders':len(successes),'failed_orders':len(failures),
            'successful_value_paise':sum(r['order_value_paise'] for r in successes),
            'failed_value_paise':sum(r['order_value_paise'] for r in failures),'ordered_quantity':sum(r['quantity'] for r in rows)}
        require(all(metrics[k]==independent[k] for k in ('successful_orders','failed_orders','successful_value_paise','failed_value_paise','ordered_quantity')) and len(rows)==independent['verified_rows'],'Silver financial and quantity reconciliation')
        exported = export_snapshot(frame,snapshot)
        qhash = write_quarantine(quarantine,invalid)
        fqhash = write_quarantine(fixture_quarantine,finvalid)
        report = {'project':15,'phase':3,'layer':'silver','run_id':run,'overall_status':'PASS',
            'completed_at_utc':utc_now(),'source_sha256':freeze['source_sha256'],'bronze_report_sha256':sha256(bronze_path),
            'bronze_independent_qa_sha256':sha256(REPORTS/'bronze_independent_qa.json'),
            'native_silver_path':str(work/'silver'),'native_classified_path':str(work/'classified'),
            'snapshot_path':snapshot.relative_to(ROOT).as_posix(),'snapshot_files_sha256':exported,
            'quarantine_path':quarantine.relative_to(ROOT).as_posix(),'quarantine_sha256':qhash,
            'fixture_quarantine_path':fixture_quarantine.relative_to(ROOT).as_posix(),'fixture_quarantine_sha256':fqhash,
            'fixture_expected_reasons':expected_reasons,'fixture':fstats,'normal':stats,'metrics':metrics,
            'deduplication_policy':'Stateful replay_run_id + event_id, no watermark, finite isolated replay; Gold handles late-event policy',
            'fixture_scope':'Derived Parquet input, not Kafka messages','quarantine_policy':'Exported from committed classified stream after bounded catch-up'}
        save_json(report_path,report)
        print('\n===== SILVER STREAMING SUMMARY =====')
        print('Normal:',{k:v for k,v in stats.items() if isinstance(v,int)})
        print('Fixture:',{k:v for k,v in fstats.items() if isinstance(v,int)})
        print('Financial metrics:',metrics)
        print('Exported Parquet files:',len(exported))
        print('Report:',report_path)
        print('===== SILVER STREAMING: PASS =====')
    finally:
        spark.stop()

if __name__=='__main__':
    main()
