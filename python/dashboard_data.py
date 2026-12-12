"""Read-only dashboard contract for the verified Phase 3 saved replay."""
from pathlib import Path
from datetime import datetime, timezone, timedelta
import hashlib
import json
import re
from collections import Counter
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
METRICS = ('valid_orders','successful_orders','failed_orders','ordered_quantity','total_order_value_paise','successful_value_paise','failed_value_paise')
REGIONS = ['North','South','East','West','Central']
LABELS = {'valid_orders':'Valid orders','successful_value_paise':'Successful transaction value','payment_failure_rate_pct':'Payment failure rate'}
COLS = ['event_time','region','product_category','sales_channel','payment_method','payment_status','quantity','order_value_paise']

def require(ok, message):
    if not ok: raise ValueError(message)

def read(p): return json.loads(p.read_text(encoding='utf-8-sig'))
def sha(p): return hashlib.sha256(p.read_bytes()).hexdigest()
def paths(root=ROOT):
    root=Path(root); out=root/'output'; phase=out/'phase3_completion_report.json'; run=read(phase)['run_id']
    require(re.fullmatch(r'[a-f0-9]{32}',run) is not None,'Invalid replay ID')
    export=out/'databricks_upload'/run
    return dict(phase=phase,pipeline=out/'scenario_runs'/run/'scenario_pipeline.json',snapshot=out/'alerts'/run/'monitoring_snapshot.json',export=export/'local_export_report.json',manifest=export/'snapshot_manifest.csv',silver=export/'silver.csv',gold=export/'gold.csv',bronze=export/'bronze.csv',source=root/'data/sales_transactions.csv',policy=out/'evaluation/anomaly_policy_freeze.json',evaluation=out/'evaluation/heldout_anomaly_evaluation.json')

def signature(root=ROOT):
    return tuple((str(p),p.stat().st_size,p.stat().st_mtime_ns) for p in paths(root).values())

def kpis(df):
    success=df['payment_status'].eq('Successful'); fail=df['payment_status'].eq('Failed'); n=len(df)
    require(int(success.sum()+fail.sum())==n,'Invalid payment status')
    return dict(valid_orders=n,successful_orders=int(success.sum()),failed_orders=int(fail.sum()),ordered_quantity=int(df['quantity'].sum()),total_order_value_paise=int(df['order_value_paise'].sum()),successful_value_paise=int(df.loc[success,'order_value_paise'].sum()),failed_value_paise=int(df.loc[fail,'order_value_paise'].sum()))

def load_bundle(root=ROOT):
    p=paths(root); phase=read(p['phase']); run=phase['run_id']; pipeline=read(p['pipeline']); snap=read(p['snapshot']); export=read(p['export']); evaluation=read(p['evaluation']); freeze=read(p['policy'])
    require(all(r['overall_status']=='PASS' for r in (phase,pipeline,snap,export,evaluation,freeze)),'Unverified input report')
    require(all(r['run_id']==run for r in (pipeline,snap,export)),'Replay mismatch')
    require(sha(p['pipeline'])==phase['scenario_pipeline_sha256']==snap['scenario_report_sha256']==export['scenario_pipeline_sha256'],'Pipeline fingerprint mismatch')
    require(sha(p['snapshot'])==phase['monitoring_snapshot_sha256'],'Monitoring fingerprint mismatch')
    require(sha(p['phase'])==export['phase3_report_sha256'],'Export phase fingerprint mismatch')
    require(sha(p['source'])==phase['source_sha256']==pipeline['source_sha256']==snap['source_sha256']==export['source_sha256']==evaluation['source_sha256']==freeze['source_sha256'],'Source fingerprint mismatch')
    require(sha(p['policy'])==phase['policy_sha256']==pipeline['policy_sha256']==export['policy_sha256']==evaluation['policy_freeze_sha256'],'Policy fingerprint mismatch')
    require(snap['policy']==freeze['policy']==evaluation['policy'] and snap['policy']['version']=='frozen-v1','Policy contents mismatch')
    require(sha(p['manifest'])==export['manifest_sha256'],'Export manifest fingerprint mismatch')
    manifest=pd.read_csv(p['manifest']).to_dict('records')
    require(manifest==export['files'] and {m['layer'] for m in manifest}=={'bronze','silver','gold'} and len(manifest)==3,'Export manifest mismatch')
    for m in manifest:
        require(sha(p[m['layer']])==m['file_sha256'],f"{m['layer']} CSV fingerprint mismatch")
        require(m['rows']==phase[m['layer']+'_rows'],f"{m['layer']} row count mismatch")
    silver=pd.read_csv(p['silver'],usecols=COLS,dtype={'quantity':'int64','order_value_paise':'int64'},keep_default_na=False)
    silver['event_time']=pd.to_datetime(silver['event_time'],utc=True,errors='raise')
    require(silver['region'].isin(REGIONS).all() and (silver['quantity']>0).all() and (silver['order_value_paise']>=0).all(),'Invalid silver fields')
    require(not silver.isna().any().any(),'Missing Silver value')
    metrics=kpis(silver)
    require(metrics==phase['business_metrics']==pipeline['metrics']==export['business_metrics']==evaluation['reference_kpis'],'Business metric mismatch')
    require(len(silver)==phase['silver_rows'],'Silver count mismatch')
    gold=pd.read_csv(p['gold'],usecols=['window_start','window_end','scope',*METRICS],dtype={m:'int64' for m in METRICS})
    for col in ('window_start','window_end'): gold[col]=pd.to_datetime(gold[col],utc=True,errors='raise')
    require(len(gold)==phase['gold_rows'] and not gold.duplicated(['window_start','scope']).any(),'Gold grain mismatch')
    require(gold['scope'].isin(['ALL',*REGIONS]).all() and (gold['window_end']-gold['window_start']).eq(pd.Timedelta(minutes=5)).all(),'Gold window mismatch')
    for overall in (True,False):
        require({m:int(v) for m,v in gold.loc[gold['scope'].eq('ALL').eq(overall),list(METRICS)].sum().items()}==metrics,'Gold totals mismatch')
    scores=pd.DataFrame(snap['scores']); alerts=pd.DataFrame(snap['alerts'])
    for df in (scores,alerts):
        df['window_start']=pd.to_datetime(df['window_start'],utc=True,errors='raise'); df['window_end']=pd.to_datetime(df['window_end'],utc=True,errors='raise')
    alerts['alert_timestamp']=pd.to_datetime(alerts['alert_timestamp'],utc=True,errors='raise')
    keys=['window_start','business_scope','metric_name']
    require(len(scores)==25920 and not scores.duplicated(keys).any(),'Score grain mismatch')
    require(len(alerts)==phase['all_scope_alerts'] and alerts['alert_id'].is_unique and alerts['replay_run_id'].eq(run).all() and alerts['model_or_rule_version'].eq('frozen-v1').all(),'Alert identity mismatch')
    require(set(map(tuple,scores.loc[scores.status.eq('ALERT'),keys].itertuples(index=False,name=None)))==set(map(tuple,alerts[keys].itertuples(index=False,name=None))) and not alerts.duplicated(keys).any(),'Alert/score mismatch')
    require(phase['heldout_metrics']==evaluation['metrics'],'Held-out evaluation mismatch')
    require(phase['bronze_rows']==phase['silver_rows']+phase['duplicate_rows']+phase['invalid_rows'],'Quality count mismatch')
    return dict(phase=phase,pipeline=pipeline,silver=silver,gold=gold,scores=scores,alerts=alerts,evaluation=evaluation,manifest=manifest)

def filter_interval(df,col,start,end):
    a=pd.Timestamp(start,tz='UTC'); b=pd.Timestamp(end,tz='UTC')+pd.Timedelta(days=1)
    require(a<b,'End date must be on or after start date')
    return df.loc[df[col].ge(a)&df[col].lt(b)].copy()

def select(bundle,start,end,scope):
    require(scope in ['ALL',*REGIONS],'Unknown scope')
    silver=filter_interval(bundle['silver'],'event_time',start,end)
    if scope!='ALL': silver=silver.loc[silver.region.eq(scope)].copy()
    frames={name:filter_interval(bundle[name],'window_start',start,end) for name in ('scores','alerts')}
    for name,df in frames.items(): frames[name]=df.loc[df.business_scope.eq(scope)].copy()
    return dict(silver=silver,**frames,kpis=kpis(silver))

def segment(df,col):
    out=[]; total=kpis(df)['successful_value_paise']
    for key,group in df.groupby(col,sort=True):
        v=kpis(group); n=v['valid_orders']; val=v['successful_value_paise']; out.append({col:key,**v,'failure_pct':100*v['failed_orders']/n if n else None,'contribution_pct':100*val/total if total else None})
    return pd.DataFrame(out,columns=[col,*METRICS,'failure_pct','contribution_pct']).sort_values('successful_value_paise',ascending=False)

def safe_ratio(a,b): return a/b if b else None

def display_alerts(df):
    fields=['window_start','window_end','alert_timestamp','business_scope','metric_name','severity','alert_direction','current_value','baseline_value','deviation_pct','anomaly_score','recommended_action','alert_id']
    result=df[fields].copy(); money=result.metric_name.eq('successful_value_paise')
    for c in ('current_value','baseline_value'): result.loc[money,c]=result.loc[money,c]/100
    result['unit']=result.metric_name.map({'successful_value_paise':'INR','valid_orders':'orders','payment_failure_rate_pct':'%'})
    result['metric_name']=result.metric_name.map(LABELS)
    return result.sort_values('window_start',ascending=False)
