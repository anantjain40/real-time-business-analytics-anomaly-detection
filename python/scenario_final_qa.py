"""Independent Windows QA of actual replay snapshots and Phase 3 closure."""
import base64, json, time, sys, subprocess, statistics, math
from collections import Counter
from importlib.metadata import version
from scenario_contract import *
from gold_reference import result_map
from anomaly_detection import publish
from silver_validation import MONEY


def main():
    import pyarrow.parquet as pq
    f,m,ref,plan,groups=load_contract();run,folder=current();r=read(folder/'scenario_pipeline.json'); assert r['overall_status']=='PASS' and r['run_id']==run
    assert r['source_sha256']==SOURCE_HASH and r['policy_sha256']==m['policy_freeze_sha256'] and r['plan_sha256']==m['replay_plan_sha256']
    ps,receipts=get_receipts(folder); checks={}
    def check(msg,ok):
        require(ok,msg);checks[msg]='PASS'
    check('Frozen scenario contract and report identity',all(s['run_id']==run and s['policy_sha256']==m['policy_freeze_sha256'] and s['plan_sha256']==m['replay_plan_sha256'] for s in ps))
    check('Publication report hashes',all(sha(folder/f'publish_{i}.json')==r['publish_reports_sha256'][str(i)] for i in (1,2)))
    check('Bronze checkpoint report hashes',all(sha(folder/f'bronze_{i}.json')==r['bronze_reports_sha256'][str(i)] for i in (1,2)))
    a,b=[read(folder/f'bronze_{i}.json') for i in (1,2)]
    start,end=bounds(receipts)
    check('Same checkpoint query, distinct execution IDs',a['overall_status']==b['overall_status']=='PASS' and a['query_id']==b['query_id'] and a['query_run_id']!=b['query_run_id'] and max(b['commits'])>max(a['commits']))
    check('Kafka offset and input reconciliation',a['ending_offsets_exclusive']==bounds(ps[0]['receipts'])[1] and b['starting_offsets']==start and b['ending_offsets_exclusive']==end and a['input_rows']==100 and b['input_rows']==14837 and b['committed_rows']==14937)
    check('Actual progress input accounting',all(sum(p['numInputRows'] for p in s['progress'])==s['input_rows'] for s in (a,b)))
    def load(layer):
        spec=r['snapshots'][layer]; fs=sorted((ROOT/spec['path']).glob('*.parquet'))
        check(layer+' exact snapshot fingerprints',bool(fs) and {p.name:sha(p) for p in fs}==spec['files'])
        return [row for p in fs for row in pq.ParquetFile(p).read().to_pylist()]
    items={i['source_row_number']:i for i in plan}; by={(p['partition'],p['offset']):p for p in receipts}; bronze=load('bronze'); seen=set(); raw_by_pos={}
    domains=read(ROOT/'output/dataset_freeze_manifest.json')['allowed_domains']; invalid={}; normalized={}
    for row in bronze:
        pos=(row['partition'],row['offset']);assert pos not in seen and pos in by;seen.add(pos);p=by[pos]
        raw=bytes(row['raw_value']);key=bytes(row['message_key']); assert digest(raw)==p['payload_sha256']==row['payload_sha256']
        assert row['topic']=='sales-events' and key.decode()==p['key'] and row['raw_json']==raw.decode() and row['kafka_timestamp'] is not None and row['ingested_at_utc'] is not None
        errors,event=classify_payload(raw,key,run,domains)
        if p['kind'] in ('business','duplicate'):
            assert not errors and business_equal(json.loads(raw),items[p['source_row_number']],run)
            normalized[pos]=event
        else:
            assert errors==({'malformed':['INVALID_JSON'],'invalid_quantity':['INVALID_INTEGER:quantity']}[p['kind']])
            invalid[pos]=(raw,errors)
        raw_by_pos[pos]=raw
    check('Every actual Bronze payload and Kafka position',len(bronze)==len(seen)==14937 and seen==set(by))
    check('Independent validation of actual Kafka reliability events',len(normalized)==14935 and len(invalid)==2)
    silver=load('silver');numbers=set()
    for row in silver:
        pos=(row['partition'],row['offset']);event=normalized[pos];number=row['source_row_number'];assert number not in numbers;numbers.add(number)
        for key in EVENT_COLUMNS+tuple(MONEY.values()): assert row[key]==event[key],(pos,key)
        for k in ('event_time','producer_time_utc'):
            t=row[k]; expected=event[k]; assert t.replace(tzinfo=timezone.utc)==expected
        assert row['payload_sha256']==by[pos]['payload_sha256']
    check('Every Silver business field, timestamp and paise value',len(silver)==14934 and numbers==set(items))
    check('Silver accounting and dedup state evidence',r['silver_stats']['input_rows']==14937 and r['silver_stats']['silver_rows']==14934 and r['silver_stats']['duplicate_rows']==1 and r['silver_stats']['invalid_rows']==2 and any(p.get('stateOperators') for p in r['silver_stats']['deduplication']['progress']))
    q=ROOT/r['quarantine_path'];qrows=[json.loads(l) for l in q.read_text(encoding='utf-8').splitlines()]
    check('Quarantine fingerprint and exact original bytes',sha(q)==r['quarantine_sha256'] and len(qrows)==2 and {(x['partition'],x['offset']) for x in qrows}==set(invalid) and all((base64.b64decode(x['raw_payload_base64']),x['reasons'])==invalid[(x['partition'],x['offset'])] for x in qrows))
    gold=result_map(load('gold'))
    check('Every Gold window and scope reconciled',gold==groups and len(gold)==6980 and r['gold_rows']==6980)
    check('Scenario financial and quantity reconciliation',totals(gold)==totals(gold,'REGIONS')==r['metrics']==ref['reference_kpis'])
    check('Gold control isolation and zero late drops', [s['input_rows'] for s in r['gold_stages']]==[14934,1] and all(s['watermark_dropped_state_rows']==0 for s in r['gold_stages']))
    started=time.perf_counter(); scores,alerts,metrics,detail=score_actual(gold,plan,run,f['policy']);seconds=time.perf_counter()-started
    check('Frozen-policy actual Gold held-out metrics',metrics==ref['metrics'])
    payload=dict(run_id=run,policy=f['policy'],source_sha256=SOURCE_HASH,scenario_report_sha256=sha(folder/'scenario_pipeline.json'),scores=scores,alerts=alerts,overall_status='PASS',coverage_basis='Verified complete derived replay plan; conservative boundary windows')
    snapshot=ROOT/'output/alerts'/run/'monitoring_snapshot.json';publish(snapshot,payload);before=sha(snapshot)
    # Recompute from identical inputs rather than only serializing the old object.
    s2,a2,m2,_=score_actual(gold,plan,run,f['policy']);publish(snapshot,dict(payload,scores=s2,alerts=a2))
    check('Frozen monitoring snapshot idempotence',sha(snapshot)==before and m2==metrics and len(alerts)==len({a['alert_id'] for a in alerts}))
    # Verify previously accepted phase evidence still intact.
    p2=read(ROOT/'output/phase2_completion_report.json')
    check('Phase 2 original artifact fingerprints',p2['overall_status']=='PASS' and all(sha(ROOT/name)==h for name,h in p2['artifact_sha256'].items()))
    original='df7d725150a94194a26ecd57c4e85771'; rp=ROOT/'output/reports'
    for layer in ('bronze','silver','gold'):
        path=rp/f'{layer}_{original}.json'; original_report=read(path); qa=read(rp/f'{layer}_independent_qa.json')
        fs=sorted((ROOT/original_report['snapshot_path']).glob('*.parquet'))
        check('Original '+layer+' report and snapshot unchanged',qa['overall_status']==original_report['overall_status']=='PASS' and sha(path)==qa[f'{layer}_report_sha256'] and {x.name:sha(x) for x in fs}==original_report['snapshot_files_sha256'])
    env=read(ROOT/'output/environment_qa_report.json'); dp=ROOT/'output/dependency_manifest.json'; deps=read(dp); host=deps['windows_python']
    check('Frozen environment and 72 installed versions',env['overall_status']=='PASS' and sha(dp)==env['dependency_manifest_sha256'] and sys.version.split()[0]==host['version'] and len(host['all_dependencies'])==72 and all(version(k)==v for k,v in host['all_dependencies'].items()))
    check('Frozen requirement files and Compose',sha(ROOT/'requirements.txt')==host['requirements_sha256'] and sha(ROOT/'requirements-lock.txt')==host['requirements_lock_sha256'] and sha(ROOT/'compose.yaml')==deps['linux_runtime']['compose_sha256'])
    check('Dependency consistency',subprocess.run([sys.executable,'-m','pip','check'],capture_output=True).returncode==0)
    check('Final source and policy unchanged',sha(SOURCE)==SOURCE_HASH and sha(OUT/'anomaly_policy_freeze.json')==m['policy_freeze_sha256'] and receipt()==f['code_sha256'])
    # Actual wall-clock measurements, no simulated alert latency claim.
    ack=sorted(float(x['ack_latency_ms']) for x in receipts)
    assert ack and all(math.isfinite(v) and v>=0 for v in ack)
    performance=dict(ack_latency_ms={'median':statistics.median(ack),'p95_nearest_rank':ack[math.ceil(0.95*len(ack))-1],'maximum':ack[-1]},publisher_sessions=[{k:s[k] for k in ('stage','acknowledged','elapsed_seconds','effective_ack_rate','target_rate')} for s in ps],bronze_sessions=[{k:s[k] for k in ('stage','input_rows','elapsed_seconds','producer_to_bronze_seconds','latency_note')} for s in (a,b)],silver_validation_seconds=r['silver_stats']['validation']['elapsed_seconds'],silver_dedup_seconds=r['silver_stats']['deduplication']['elapsed_seconds'],gold_stage_seconds=[s['elapsed_seconds'] for s in r['gold_stages']],actual_gold_scoring_seconds=seconds,live_alert_delivery_latency_seconds=None,dashboard_refresh_latency_seconds=None)
    report=dict(project=15,phase=3,run_id=run,overall_status='PASS',checks=checks,checks_passed=len(checks),checks_failed=0,source_sha256=SOURCE_HASH,policy_sha256=m['policy_freeze_sha256'],scenario_pipeline_sha256=sha(folder/'scenario_pipeline.json'),monitoring_snapshot_sha256=before,bronze_rows=14937,silver_rows=14934,duplicate_rows=1,invalid_rows=2,gold_rows=len(gold),business_metrics=totals(gold),heldout_metrics=metrics,all_scope_alerts=len(alerts),performance=performance,limitations=['Controlled graceful stop and checkpoint restart; not arbitrary crash recovery.','Catch-up ingestion delay includes deliberate producer backlog and restart pause.','Actual injected historical replay is not a commercial live stream.','Dashboard live refresh and alert delivery latency remain pending Phase 4.'])
    save(ROOT/'output/phase3_completion_report.json',report)
    print('\n===== PHASE 3 FINAL SUMMARY =====');print('Checks passed:',len(checks),'| failed: 0');print('Bronze: 14937 | Silver: 14934 | duplicate: 1 | invalid: 2 | Gold:',len(gold));print('Held-out TP/FP/FN/TN:',*[metrics[k] for k in ('tp','fp','fn_all','tn')]);print('All-scope alerts:',len(alerts));print('Performance:',json.dumps(performance));print('Report:',ROOT/'output/phase3_completion_report.json');print('===== PHASE 3 TECHNICAL CLOSURE: PASS =====')
if __name__=='__main__':main()
