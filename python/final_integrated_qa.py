"""Read-only final evidence QA. No broker, Spark, or cloud session is started."""
import ast
import csv
import hashlib
import json
import subprocess
import sys
from collections import Counter
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))
ROOT = SCRIPT_DIR.parent
OUT = ROOT / 'output'
RUN = '7d5812a65dcf4f8b9463295b79d0ac0a'
POLICY_HASH = 'a690a1fc1e28511b2da49d24fe16a5120ab8077fb2e995a3393fe72dfa4a11c3'
NOTEBOOK_HASH = 'b7d5cf4130e6725f52cbfb7790a95bc9f3c2a6519324e6e22d8b35ffb2a4167d'
REPORT_HASH = '3d3f87faf9f08bf152c2940eea69d23427190b20f5d91795ac6acac154074895'
TESTS = {'test_anomaly_detection.py':10, 'test_anomaly_evaluation.py':4,
         'test_dashboard_data.py':9, 'test_live_contract.py':4,
         'test_continuous_contract.py':4, 'test_launcher_support.py':8}


def need(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_text(encoding='utf-8-sig'))


def confined(path):
    path = path.resolve()
    need(path.is_relative_to(ROOT.resolve()), f'Path outside project: {path}')
    return path


def rowset(hashes):
    return hashlib.sha256(''.join(sorted(hashes)).encode('ascii')).hexdigest()


def csv_rowset(path, columns):
    # Same canonical string encoding as databricks_snapshot_export.py.
    hashes = []
    with path.open(encoding='utf-8', newline='') as handle:
        rows = csv.reader(handle)
        need(next(rows) == [*columns, 'row_sha256'], f'CSV header mismatch: {path.name}')
        for row in rows:
            need(len(row) == len(columns)+1, f'CSV width mismatch: {path.name}')
            actual = hashlib.sha256('\x1f'.join(row[:-1]).encode('utf-8')).hexdigest()
            need(actual == row[-1], f'CSV row digest mismatch: {path.name}')
            hashes.append(actual)
    return len(hashes), rowset(hashes)



def main():
    import nbformat
    import pyarrow.parquet as pq
    from executive_report import validate, verify_hashes, render
    from final_notebook_qa import NOTEBOOK, inspect_notebook
    from scenario_contract import load_contract, get_receipts, bounds, score_actual
    from gold_reference import aggregate, result_map, totals
    from dashboard_data import load_bundle, paths
    from databricks_snapshot_export import COLS, row_values
    from phase4_final_qa import CLOUD, CLOUD_HASH, CLOUD_ROWSETS, cloud_evidence, continuous_check, verified_live, BOUNDED, CONTINUOUS, LAUNCHER
    from continuous_contract import templates
    from jupyter_client import KernelManager
    checks = {}; inputs = {}; rowsets = {}; test_results = {}
    def record(path):
        path = confined(path)
        key = path.relative_to(ROOT).as_posix(); h = sha(path)
        need(key not in inputs or inputs[key] == h, f'Evidence changed: {key}')
        inputs[key] = h
    def check(label, condition=True):
        need(condition, label); checks[label] = 'PASS'; print(label+' | PASS', flush=True)
    def evidence(path):
        record(path); return read(path)
    # Snapshot the accepted phase reports; never rerun a writer that would change their fingerprints.
    p3path=OUT/'phase3_completion_report.json'; p4path=OUT/'phase4_completion_report.json'
    p3=evidence(p3path); p4=evidence(p4path)
    check('Accepted Phase 3 and Phase 4 closure', p3['overall_status']==p4['overall_status']=='PASS' and p3['checks_passed']==27 and p4['checks_passed']==26 and p3['checks_failed']==p4['checks_failed']==0 and p4['regression_tests']==25 and p3['run_id']==p4['run_id']==RUN)
    verify_hashes(ROOT,p4['artifact_sha256'])
    for name in p4['artifact_sha256']: record(ROOT/name)
    check('Every Phase 4 frozen artifact fingerprint')
    f,m,ref,plan,reference=load_contract()
    policy=OUT/'evaluation/anomaly_policy_freeze.json'
    check('Frozen source, scenario and policy', sha(policy)==p3['policy_sha256']==p4['policy_sha256']==POLICY_HASH and len(plan)==14934 and len(reference)==6980 and totals(reference)==p3['business_metrics'])
    for name in ('anomaly_policy_freeze.json','anomaly_injection_manifest.json','scenario_replay_plan.jsonl','heldout_anomaly_evaluation.json','heldout_window_scores.csv','heldout_alerts.json'): record(OUT/'evaluation'/name)
    # Actual native-export Parquet files, not just CSV or precomputed summary totals.
    folder=OUT/'scenario_runs'/RUN; pipeline_path=folder/'scenario_pipeline.json'; r=evidence(pipeline_path)
    check('Scenario pipeline report identity', sha(pipeline_path)==p3['scenario_pipeline_sha256'] and r['overall_status']=='PASS' and r['run_id']==RUN)
    ps,receipts=get_receipts(folder); begin,end=bounds(receipts)
    for i in (1,2):
        for prefix, field in (('publish','publish_reports_sha256'),('bronze','bronze_reports_sha256')):
            path=folder/f'{prefix}_{i}.json';record(path);need(sha(path)==r[field][str(i)],f'Changed {prefix} receipt {i}')
    a,b=[read(folder/f'bronze_{i}.json') for i in (1,2)]
    check('Kafka receipt continuity and checkpoint restart',len(receipts)==14937 and a['query_id']==b['query_id'] and a['query_run_id']!=b['query_run_id'] and max(b['commits'])>max(a['commits']) and b['starting_offsets']==begin and b['ending_offsets_exclusive']==end and b['committed_rows']==14937)
    rows={}
    for layer, count in (('bronze',14937),('silver',14934),('gold',6980)):
        spec=r['snapshots'][layer]; fs=sorted(confined(ROOT/spec['path']).glob('*.parquet'))
        need(bool(fs) and {p.name:sha(p) for p in fs}==spec['files'], f'{layer} snapshot fingerprint mismatch')
        for p in fs: record(p)
        rows[layer]=[v for p in fs for v in pq.ParquetFile(p).read().to_pylist()]
        check(f'Actual {layer.title()} Parquet fingerprints and row count',len(rows[layer])==count)
    by={(x['partition'],x['offset']):x for x in receipts}
    seen=set()
    for row in rows['bronze']:
        pos=(row['partition'],row['offset']); raw=bytes(row['raw_value'])
        need(pos not in seen and pos in by and hashlib.sha256(raw).hexdigest()==row['payload_sha256']==by[pos]['payload_sha256'] and bytes(row['message_key']).decode()==by[pos]['key'] and raw.decode()==row['raw_json'],f'Bronze payload mismatch: {pos}')
        seen.add(pos)
    check('All 14,937 raw payloads and offsets reconciled',seen==set(by))
    q=confined(ROOT/r['quarantine_path']);record(q)
    invalid=[json.loads(line) for line in q.read_text(encoding='utf-8').splitlines()]
    check('Duplicate and invalid accounting',sha(q)==r['quarantine_sha256'] and len(invalid)==2 and Counter(by[(x['partition'],x['offset'])]['kind'] for x in invalid)==Counter({'malformed':1,'invalid_quantity':1}) and len(rows['bronze'])-len(rows['silver'])==3 and r['silver_stats']['duplicate_rows']==1 and r['silver_stats']['invalid_rows']==2)
    silver=rows['silver']; gold=result_map(rows['gold'])
    check('All 6,980 Gold aggregates independently reproduced',len({x['event_id'] for x in silver})==14934 and aggregate(silver)==gold==reference and totals(gold)==totals(gold,'REGIONS')==p3['business_metrics'])
    scores, alerts, heldout, _=score_actual(gold,plan,RUN,f['policy'])
    snap_path=OUT/'alerts'/RUN/'monitoring_snapshot.json';snap=evidence(snap_path)
    check('Frozen held-out evaluation and alert identities',heldout==p3['heldout_metrics'] and len(scores)==len(snap['scores'])==25920 and len(alerts)==len(snap['alerts'])==290 and {x['alert_id'] for x in alerts}=={x['alert_id'] for x in snap['alerts']})
    # Recheck the retained actual live evidence without starting live services.
    lp=OUT/'live_demo'/BOUNDED;lq=evidence(lp/'live_qa.json');ls,lc,pub=verified_live(lp,lq,POLICY_HASH)
    check('Bounded live transport and observation evidence',ls['received']==527 and len(ls['gold'])==178 and len(ls['alerts'])==11 and sha(lp/'receipts.jsonl')==pub['receipts_sha256'] and lq['observed_generations']==20 and lq['generations']==22)
    by_template=templates()
    for run,count,ng,na,key in ((CONTINUOUS,447,126,5,'continuous_live'),(LAUNCHER,339,96,5,'launcher_run')):
        result=continuous_check(OUT/'continuous_demo'/run,f['policy'],POLICY_HASH,by_template,count)
        check(key+' exact retained run reconciliation',result['metrics']==p4[key]['metrics'] and result['snapshot_sha256']==p4[key]['snapshot_sha256'] and result['finalized_gold_rows']==ng and result['alerts']==na)
        if key=='launcher_run':
            check('Launcher pause and resume receipt',result['pause_receipts']==p4[key]['pause_receipts'] and any(x['orders']==218 and x['reason']=='RESUME' and x['seconds']>0 for x in result['pause_receipts']))
    bundle=load_bundle(ROOT); pathmap=paths(ROOT)
    for p in pathmap.values():record(p)
    check('Historical dashboard bundle',len(bundle['silver'])==14934 and len(bundle['gold'])==6980 and len(bundle['alerts'])==290)
    # Compare cloud CSV row digests directly to actual Parquet row digests.
    for layer, count in (('bronze',14937),('silver',14934),('gold',6980)):
        local_count,local_hash=csv_rowset(pathmap[layer],COLS[layer])
        parquet_hash=rowset([hashlib.sha256('\x1f'.join(row_values(layer,x)).encode('utf-8')).hexdigest() for x in rows[layer]])
        need(local_count==count and local_hash==parquet_hash==CLOUD_ROWSETS[layer]==p4['cloud_rowsets'][layer],f'Cloud {layer} rowset mismatch')
        rowsets[layer]={'rows':count,'rowset_sha256':local_hash}
        check(f'Cloud {layer.title()} rowset independently recomputed')
    record(CLOUD);check('Executed Databricks notebook and saved completion markers',cloud_evidence(CLOUD,CLOUD_HASH)==p4['cloud'])
    check('AWS scope accurately recorded',p4['aws_s3'].startswith('OMITTED'))
    del rows, silver, bundle
    bpath=OUT/'business_impact/business_impact_report.json';business=evidence(bpath)
    ev=evidence(OUT/'evaluation/heldout_anomaly_evaluation.json');freeze=evidence(policy)
    verify_hashes(ROOT,business['input_sha256']);verify_hashes(bpath.parent,business['artifact_sha256'])
    for n in business['input_sha256']:record(ROOT/n)
    for n in business['artifact_sha256']:record(bpath.parent/n)
    validate(p3,p4,business,ev,freeze,snap)
    check('Six incidents, seven misses and all 17 segments reconciled',sha(bpath)==p4['business_impact_sha256'])
    ep=OUT/'reports/executive_decision_report.md';eqp=OUT/'reports/executive_report_qa.json';eq=evidence(eqp);record(ep)
    verify_hashes(ROOT,eq['input_sha256'])
    check('Executive report reproduced exactly',eq['overall_status']=='PASS' and sha(ep)==eq['report_sha256']==REPORT_HASH and render(p3,p4,business,ev,freeze,snap)==ep.read_text(encoding='utf-8') and eq['words']==2995)
    nqpath=OUT/'reports/final_notebook_qa.json';nq=evidence(nqpath);record(NOTEBOOK)
    stats=inspect_notebook(nbformat.read(NOTEBOOK,as_version=4))
    check('Saved final notebook and execution QA',nq['overall_status']=='PASS' and all(nq[k]==v for k,v in stats.items()) and sha(NOTEBOOK)==nq['notebook_sha256']==NOTEBOOK_HASH and sha(eqp)==nq['executive_qa_sha256'] and sha(p4path)==nq['phase4_sha256'] and sha(ep)==nq['executive_report_sha256'])
    dep_path=OUT/'dependency_manifest.json';dep=evidence(dep_path);env=evidence(OUT/'environment_qa_report.json');host=dep['windows_python']
    check('Frozen environment and 72 installed versions',env['overall_status']=='PASS' and sha(dep_path)==env['dependency_manifest_sha256'] and sys.version.split()[0]==host['version'] and len(host['all_dependencies'])==72 and all(version(k)==v for k,v in host['all_dependencies'].items()))
    for name, expected in (('requirements.txt',host['requirements_sha256']),('requirements-lock.txt',host['requirements_lock_sha256']),('compose.yaml',dep['linux_runtime']['compose_sha256'])):
        path=ROOT/name;record(path);need(sha(path)==expected,'Frozen configuration changed: '+name)
    check('Dependency consistency',subprocess.run([sys.executable,'-m','pip','check'],cwd=ROOT).returncode==0)
    # Inspect default manager binding only; cannot retrospectively establish binding of an exited kernel.
    km=KernelManager(kernel_name='python3')
    check('Current default Jupyter kernel binding is loopback',km.ip in ('127.0.0.1','::1','localhost'))
    for path in [ROOT/'app.py',*sorted(SCRIPT_DIR.glob('*.py')),*sorted((ROOT/'pages').glob('*.py')),*sorted((ROOT/'tests').glob('*.py'))]:
        ast.parse(path.read_text(encoding='utf-8-sig'),filename=path.name,feature_version=(3,10));record(path)
    check('Application, analytical and QA source syntax')
    for name,count in TESTS.items():
        path=ROOT/'tests'/name;record(path)
        result=subprocess.run([sys.executable,'-u',str(path)],cwd=ROOT,capture_output=True,text=True,encoding='utf-8',errors='replace')
        print(result.stdout+result.stderr,flush=True)
        check(f'{name} ({count} tests)',result.returncode==0 and f'Ran {count} tests' in result.stdout+result.stderr)
        test_results[name]=count
    check('All upstream evidence preserved',all(sha(ROOT/n)==h for n,h in inputs.items()))
    report=dict(project=15,phase=5,steps=['5.4','5.5','5.6'],overall_status='PASS',verified_at_utc=datetime.now(timezone.utc).isoformat(),checks=checks,checks_passed=len(checks),checks_failed=0,regression_tests=sum(test_results.values()),test_counts=test_results,run_id=RUN,policy_sha256=POLICY_HASH,business_metrics=p3['business_metrics'],heldout_metrics=heldout,cloud_rowsets=rowsets,notebook=stats,notebook_sha256=NOTEBOOK_HASH,executive_report_sha256=REPORT_HASH,aws_s3=p4['aws_s3'],artifact_sha256=inputs,limitations=['Read-only replay of saved evidence; no new Kafka, Spark or Databricks execution.','Default Jupyter binding checked now; not retrospective proof of prior kernel binding or encryption.','Cloud is a bounded snapshot; financial results are synthetic.','Publication and privacy review are separate pending steps.'])
    dest=OUT/'reports/final_integrated_qa.json';tmp=dest.with_suffix('.json.tmp');tmp.write_text(json.dumps(report,indent=2),encoding='utf-8');tmp.replace(dest)
    print('\nChecks passed:',len(checks),'| failed: 0');print('Regression tests:',sum(test_results.values()));print('Cloud rows:',rowsets);print('Report:',dest);print('===== FINAL INTEGRATED PROJECT QA: PASS =====')


if __name__=='__main__':main()
