"""Read-only Phase 4 closure against accepted local/cloud and live evidence."""
import ast, csv, json, math, subprocess, sys
from collections import Counter
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
import nbformat
from scenario_contract import ROOT, load_contract, sha, read
from dashboard_data import load_bundle, paths, kpis
from continuous_contract import templates, event_at, validate_config, KEEP, utc, METRICS, epoch, aggregate, totals, grid, score_windows, result_map
from anomaly_evaluation import normalize
from live_contract import atomic

OUT=ROOT/'output'
PHASE=OUT/'phase3_completion_report.json'
POLICY=OUT/'evaluation/anomaly_policy_freeze.json'
CLOUD=ROOT/'databricks/project15_medallion_cloud_executed.ipynb'
BOUNDED='6d1a9bf8d7494568b7c8b9f6eac647f8'
CONTINUOUS='e26a21910d444f5b8847ff0355d3dfda'
LAUNCHER='11147a99e21d4efa9ab7657d7b6f7077'
CLOUD_HASH='3c043828c1f05b2a1e6c024718939d0f84cb9170f55bc8a9ab888abc7895c006'
CLOUD_ROWSETS={'bronze':'977b95edf885440ca1c4cbc7d5fbc0168ba4f36783bbbddf9aeb10970b077a15','silver':'2f7642bfce4e6a66540b56e6de4ca5f7b349c8db12e8dbcef06da91e566c4066','gold':'088e0c210a9c111919c6e4f72cbc74d741b3031b6eb93659e595bca92912a05c'}

def need(ok,msg):
    if not ok: raise AssertionError(msg)

def delay(a,b):
    v=(datetime.fromisoformat(b)-datetime.fromisoformat(a)).total_seconds()
    need(math.isfinite(v) and v>=0,'Invalid observation delay');return v

def cloud_evidence(path,expected_hash):
    need(sha(path)==expected_hash,'Executed notebook fingerprint changed')
    nb=nbformat.read(path,as_version=4);nbformat.validate(nb)
    cells=[c for c in nb.cells if c.cell_type=='code']; outputs=[o for c in cells for o in c.get('outputs',[])]
    need(len(cells)==6 and len(outputs)==9 and not any(o.output_type=='error' for o in outputs),'Cloud notebook cell/output mismatch')
    text='\n'.join(o.get('text','') for o in outputs if o.output_type=='stream')
    for marker in ('CLOUD TRANSFER ROWSET QA: PASS','DATABRICKS MEDALLION AND DELTA QA: PASS'):
        need(marker in text,'Missing cloud marker: '+marker)
    return dict(code_cells=len(cells),saved_outputs=len(outputs),errors=0,sha256=expected_hash)

def verified_live(folder,report,policy_hash):
    s=read(folder/'snapshot.json');c=read(folder/'complete.json');p=read(folder/'publisher.json')
    need(all(x['run_id']==folder.name for x in (s,c,p,report)),'Live run identity mismatch')
    need(c['overall_status']==p['overall_status']==report['overall_status']=='PASS','Live status mismatch')
    need(report['policy_sha256']==policy_hash,'Live policy mismatch')
    need(sha(folder/'snapshot.json')==c['snapshot_sha256']==report['snapshot_sha256'],'Live snapshot hash mismatch')
    need(sha(folder/'publisher.json')==report['publisher_sha256'],'Publisher hash mismatch')
    return s,c,p

def continuous_check(folder,policy,policy_hash,by,expected_count):
    cfg=read(folder/'config.json');validate_config(cfg,policy,policy_hash)
    s=read(folder/'snapshot.json');c=read(folder/'complete.json');p=read(folder/'publisher.json');ready=read(folder/'ready.json')
    need(not (folder/'failed.json').exists(),'Continuous run contains failure evidence')
    need(all(x['run_id']==folder.name for x in (cfg,s,c,p,ready)),'Continuous run identity mismatch')
    need(c['overall_status']==p['overall_status']=='PASS','Continuous run not completed')
    need(sha(folder/'snapshot.json')==c['snapshot_sha256'] and sha(folder/'publisher.json')==c['publisher_sha256'],'Continuous snapshot/publisher fingerprint mismatch')
    n=s['received'];need(n==p['acknowledged']==c['received']==expected_count,'Continuous count mismatch')
    need(c['query_id']==ready['query_id'] and c['execution_id']==ready['execution_id'] and s['last_batch_id']==c['last_batch_id'] and s['last_batch_id'] in c['commits'],'Continuous checkpoint evidence mismatch')
    need(s['chain']==p['chain'] and s['last_offset']==cfg['start_offset']+n-1,'Continuous offset or payload-chain mismatch')
    stamp=utc(cfg['event_start']);rows=[normalize(event_at(i,cfg,by,stamp)) for i in range(n)];g=aggregate(rows)
    need(totals(g)==s['metrics']==p['metrics'],'Continuous independent financial reconciliation failed')
    start=cfg['event_start'];final=max((start+15*(n-1)-120)//300*300-300,start-300)
    complete={k:v for k,v in g.items() if k[0]<=final};keep_from=max(start,final-(KEEP-1)*300)
    need(s['last_finalized']==final and s['finalized_gold_count']==len(complete),'Continuous finalized count mismatch')
    need(result_map(s['groups'])=={k:v for k,v in g.items() if k[0]>=keep_from},'Continuous retained Gold mismatch')
    _,alerts=score_windows(grid(complete,start,final+300,start,final+300),cfg['run_id'],policy)
    need(s['alert_count']==len(alerts),'Continuous alert count mismatch')
    fields=('alert_id','business_scope','metric_name','window_start','alert_direction','severity','detection_rule')
    sig=lambda a:tuple(a[k] for k in fields)
    need(Counter(map(sig,s['recent_alerts']))==Counter(sig(a) for a in alerts if epoch(a['window_start'])>=keep_from),'Continuous alert decision mismatch')
    need(len(s['groups'])<=6*(KEEP+2) and len(s['history'])<=100,'Retention limit failed')
    bygen={x['generation']:x for x in s['history']};sessions=[]
    for path in (folder/'observations').glob('*.json'):
        obs=read(path)
        if len(obs)<3 or obs[-1]['generation']!=s['generation'] or obs[-1]['received']!=n:continue
        need(all(a['generation']<b['generation'] and a['received']<b['received'] and a['alert_count']<=b['alert_count'] for a,b in zip(obs,obs[1:])),'Invalid continuous observations')
        for o in obs:
            if o['generation'] in bygen:
                h=bygen[o['generation']];need(all(o[k]==h[k] for k in ('received','alert_count','published_at_utc')),'Observation/snapshot mismatch')
            delay(o['published_at_utc'],o['observed_at_utc'])
        sessions.append((path,obs))
    need(bool(sessions),'No changing dashboard session with final count')
    observation_path,obs=max(sessions,key=lambda pair:len(pair[1]))
    pauses=[];receipt=folder/'pause_receipts.jsonl'
    if receipt.exists():
        for line in receipt.read_text(encoding='utf-8').splitlines():
            r=json.loads(line);need(0<=r['acknowledged']==r['end_acknowledged']<=n and r['reason'] in ('RESUME','STOP'),'Invalid pause receipt')
            pauses.append(dict(orders=r['acknowledged'],reason=r['reason'],seconds=delay(r['paused_at_utc'],r['ended_at_utc'])))
    return dict(run_id=folder.name,received=n,metrics=s['metrics'],generations=s['generation'],observed_generations=len(obs),finalized_gold_rows=s['finalized_gold_count'],alerts=s['alert_count'],pre_final_alert_observed=any(o['alert_count']>0 and o['received']<n for o in obs),pause_receipts=pauses,observation_file=observation_path.name,observation_evidence='server-side fragment; not browser paint',snapshot_sha256=c['snapshot_sha256'])

def main():
    checks={};inputs={}
    def check(label,ok=True):
        need(ok,label);checks[label]='PASS';print(label+' | PASS',flush=True)
    def record(path):inputs[str(path.relative_to(ROOT))]=sha(path)
    f,m,ref,plan,g=load_contract();p=read(PHASE);h=sha(POLICY)
    check('Frozen scenario and Phase 3 closure',p['overall_status']=='PASS' and p['checks_passed']==27 and p['checks_failed']==0 and p['policy_sha256']==h and p['business_metrics']==totals(g))
    b=load_bundle(ROOT);check('Saved dashboard source and snapshot integrity',kpis(b['silver'])==p['business_metrics'] and (len(b['silver']),len(b['gold']),len(b['scores']),len(b['alerts']))==(14934,6980,25920,290))
    for path in paths(ROOT).values():record(path)
    check('Cloud transfer rowset fingerprints',{r['layer']:r['rowset_sha256'] for r in b['manifest']}==CLOUD_ROWSETS)
    cloud=cloud_evidence(CLOUD,CLOUD_HASH);record(CLOUD);check('Executed Databricks notebook integrity and completion')
    check('Saved held-out evaluation',tuple(p['heldout_metrics'][k] for k in ('tp','fp','fn_all','tn'))==(5,17,7,1417))
    lf=OUT/'live_demo'/BOUNDED;lq=read(lf/'live_qa.json');ls,lc,lp=verified_live(lf,lq,h)
    check('Bounded live run counts and identities',ls['received']==lp['acknowledged']==527 and lq['received']==527 and len(ls['gold'])==lq['finalized_gold_rows']==178 and len(ls['alerts'])==lq['alerts']==11 and lq['metrics']==ls['metrics'])
    check('Bounded live report fingerprints',sha(lf/'complete.json')==lq['complete_sha256'] and sha(lf/'publisher.json')==lq['publisher_sha256'] and sha(lf/'receipts.jsonl')==lp['receipts_sha256'])
    check('Bounded live dashboard evidence',lq['generations']==22 and lq['observed_generations']==20 and len(lq['observed_counts'])==20 and lq['observed_counts'][-1]==527 and all(a<b for a,b in zip(lq['observed_counts'],lq['observed_counts'][1:])))
    for name in ('snapshot.json','complete.json','publisher.json','live_qa.json','receipts.jsonl'):record(lf/name)
    by=templates();cf=OUT/'continuous_demo'/CONTINUOUS;cq=read(cf/'qa.json');c1=continuous_check(cf,f['policy'],h,by,447)
    check('Continuous live run exact independent reconciliation',c1['alerts']==5 and c1['finalized_gold_rows']==126 and c1['metrics']==cq['metrics'])
    check('Continuous live latency evidence',cq['overall_status']=='PASS' and cq['policy_sha256']==h and cq['snapshot_sha256']==c1['snapshot_sha256'] and cq['observed_generations']==cq['generations']==19 and c1['pre_final_alert_observed'])
    record(cf/'qa.json');lf2=OUT/'continuous_demo'/LAUNCHER;c2=continuous_check(lf2,f['policy'],h,by,339)
    check('Launcher run exact independent reconciliation',c2['alerts']==5 and c2['finalized_gold_rows']==96 and c2['metrics']['successful_value_paise']==331466631 and c2['metrics']['successful_orders']==315)
    for folder,summary in ((cf,c1),(lf2,c2)):
        record(folder/'observations'/summary['observation_file'])
        for name in ('config.json','ready.json','snapshot.json','complete.json','publisher.json'):record(folder/name)
        if (folder/'pause_receipts.jsonl').exists():record(folder/'pause_receipts.jsonl')
    print('Launcher pause receipts:',c2['pause_receipts'] or 'not recorded for this run; user-reported controls remain separate')
    check('Distinct preserved continuous run identities',c1['run_id']!=c2['run_id'])
    d=OUT/'business_impact';br=read(d/'business_impact_report.json');record(d/'business_impact_report.json')
    check('Business investigation identity and upstream fingerprints',br['overall_status']=='PASS' and br['run_id']==p['run_id'] and br['policy_sha256']==h and all(sha(ROOT/name)==v for name,v in br['input_sha256'].items()))
    check('Six-incident financial bridge',br['replay']==p['business_metrics'] and len(br['incidents'])==6 and all(sum(r['delta'][k] for r in br['incidents'])==br['delta'][k]==br['replay'][k]-br['baseline'][k] for k in METRICS))
    check('Missed and nonlabel alert investigation',br['heldout']==p['heldout_metrics'] and br['misses_by_gate']=={'DIRECTIONAL_Z_SCORE':7} and br['false_alerts_by_metric']=={'successful_value_paise':10,'payment_failure_rate_pct':7})
    check('Incremental payment exposure',br['incremental_payment_exposure_paise']==31817466 and br['heldout_payment_exposure_paise']==7948641)
    expected={'incident_impacts.csv':6,'missed_observations.csv':7,'nonlabel_alerts.csv':17,'segment_performance.csv':17,'recovery_scenarios.csv':12,'review_workload.csv':3}
    # Dimension cardinalities: 5 regions + 5 categories + 3 channels + 4 payment methods.
    need(set(br['artifact_sha256'])==set(expected),'Business export set mismatch')
    for name,n in expected.items():
        path=d/name;need(sha(path)==br['artifact_sha256'][name],name+' changed')
        with path.open(encoding='utf-8',newline='') as handle:need(sum(1 for _ in csv.DictReader(handle))==n,name+' row count mismatch')
        record(path)
    check('Six business CSV exports exact fingerprints and row counts')
    dep=OUT/'dependency_manifest.json';env=read(OUT/'environment_qa_report.json');deps=read(dep);host=deps['windows_python']
    check('Frozen environment and 72 installed versions',env['overall_status']=='PASS' and sha(dep)==env['dependency_manifest_sha256'] and sys.version.split()[0]==host['version'] and len(host['all_dependencies'])==72 and all(version(k)==v for k,v in host['all_dependencies'].items()))
    check('Requirements and Compose integrity',sha(ROOT/'requirements.txt')==host['requirements_sha256'] and sha(ROOT/'requirements-lock.txt')==host['requirements_lock_sha256'] and sha(ROOT/'compose.yaml')==deps['linux_runtime']['compose_sha256'])
    check('Dependency consistency',subprocess.run([sys.executable,'-m','pip','check'],cwd=ROOT).returncode==0)
    for path in (dep,OUT/'environment_qa_report.json',ROOT/'requirements.txt',ROOT/'requirements-lock.txt',ROOT/'compose.yaml'):record(path)
    scripts=['app.py','python/dashboard_data.py','python/dashboard_charts.py','python/live_contract.py','python/live_publish.py','python/live_stream.py','python/live_final_qa.py','pages/1_Live_Replay.py','python/continuous_contract.py','python/continuous_publish.py','python/continuous_stream.py','python/continuous_final_qa.py','pages/2_Continuous_Live.py','python/launcher_support.py','python/dashboard_launcher.py','python/launcher_run_qa.py','python/business_impact.py','python/databricks_snapshot_export.py','python/phase4_final_qa.py']
    for name in scripts:
        path=ROOT/name;ast.parse(path.read_text(encoding='utf-8-sig'),filename=name,feature_version=(3,10));record(path)
    check('Phase 4 Python source syntax')
    tests={'test_dashboard_data.py':9,'test_live_contract.py':4,'test_continuous_contract.py':4,'test_launcher_support.py':8}
    for name,n in tests.items():
        path=ROOT/'tests'/name;record(path);r=subprocess.run([sys.executable,'-u',str(path)],cwd=ROOT,capture_output=True,text=True,encoding='utf-8',errors='replace');print(r.stdout+r.stderr,flush=True)
        check(f'{name} ({n} tests)',r.returncode==0 and f'Ran {n} tests' in r.stdout+r.stderr)
    check('Upstream evidence preserved',all(sha(ROOT/name)==v for name,v in inputs.items()))
    report=dict(project=15,phase=4,overall_status='PASS',verified_at_utc=datetime.now(timezone.utc).isoformat(),checks=checks,checks_passed=len(checks),checks_failed=0,run_id=p['run_id'],policy_sha256=h,cloud=cloud,cloud_rowsets=CLOUD_ROWSETS,business_metrics=p['business_metrics'],heldout_metrics=p['heldout_metrics'],bounded_live=lq,continuous_live=cq,launcher_run=c2,launcher_controls_runtime='User reported all controls working; stopped screenshot verified. Pause receipts independently checked when present. Repeat restart action not inferred from distinct run IDs.',business_impact_sha256=sha(d/'business_impact_report.json'),regression_tests=sum(tests.values()),aws_s3='OMITTED: optional; no paid cloud services introduced',artifact_sha256=inputs,limitations=['Cloud snapshot evidence is a saved executed notebook, not a live cloud connection.','Live latency is server-side fragment observation, not browser paint.','Synthetic transaction streams; no commercial revenue or loss claims.','Launcher control runtime evidence is distinguished from automated regression and saved run reconciliation.'])
    atomic(OUT/'phase4_completion_report.json',report)
    print('\n===== PHASE 4 FINAL SUMMARY =====');print('Checks passed:',len(checks),'| failed: 0');print('Regression tests:',sum(tests.values()));print('Cloud Gold:',len(b['gold']),'| bounded live:',lq['received'],'| continuous:',c1['received'],'| launcher:',c2['received']);print('Business incidents:',len(br['incidents']),'| missed observations:',len(br['misses']));print('AWS S3: OMITTED');print('Report:',OUT/'phase4_completion_report.json');print('===== PHASE 4 TECHNICAL CLOSURE: PASS =====')
if __name__=='__main__':main()
