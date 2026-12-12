"""Read published Gold Parquet on Windows and reconcile with the frozen CSV."""
import argparse
import hashlib
import json
from pathlib import Path
from gold_reference import aggregate, result_map, totals, source_rows, expected_fixture, epoch
import pyarrow.parquet as pq

ROOT=Path(__file__).resolve().parents[1]
REPORTS=ROOT/'output/reports'
DEFAULT_RUN='df7d725150a94194a26ecd57c4e85771'


def read(path): return json.loads(path.read_text(encoding='utf-8-sig'))
def sha(path): return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    p=argparse.ArgumentParser();p.add_argument('--run-id',default=DEFAULT_RUN);run=p.parse_args().run_id
    checks={}
    def check(name,ok):
        checks[name]='PASS' if ok else 'FAIL'
        print(f'{len(checks):02d}. {name:<58} | {checks[name]}')
        assert ok,name
    gp=REPORTS/f'gold_{run}.json';sp=REPORTS/f'silver_{run}.json';qp=REPORTS/'silver_independent_qa.json'
    gold=read(gp);silver=read(sp);qa=read(qp)
    source=ROOT/'data/sales_transactions.csv';freeze=read(ROOT/'output/dataset_freeze_manifest.json')
    producer=read(ROOT/'output/replays'/run/'producer_manifest.json')
    print('\n===== INDEPENDENT GOLD QA =====')
    check('Gold and Silver report identity',gold['overall_status']==silver['overall_status']==qa['overall_status']=='PASS' and gold['run_id']==silver['run_id']==qa['run_id']==producer['run_id']==run and gold['silver_report_sha256']==sha(sp) and gold['silver_qa_sha256']==sha(qp))
    check('Frozen source fingerprint',sha(source)==freeze['source_sha256']==gold['source_sha256']==silver['source_sha256']==producer['source_sha256'])
    check('Window and watermark policy',(gold['window_seconds'],gold['watermark_seconds'])==(300,120))
    b=gold['business_stages'];f=gold['fixture_stages']
    check('Business and control event counts',[s['input_rows'] for s in b]==[100,1] and gold['business_input_events']==100 and gold['business_control_events']==1)
    check('Fixture and control event counts',[s['input_rows'] for s in f]==[2,1,2,1] and (gold['fixture_accepted'],gold['fixture_too_late'],gold['fixture_control_events'])==(3,1,2))
    check('Persistent query identity and distinct executions',all(len({s['query_id'] for s in x})==1 and len({s['query_run_id'] for s in x})==len(x) for x in (b,f)))
    check('Checkpoint progression',all(set(a['commits']) < set(z['commits']) for x in (b,f) for a,z in zip(x,x[1:])))
    check('Streaming state operators recorded',all(any(p.get('stateOperators') for p in s['progress']) for s in b+f))
    check('Late-row Spark evidence',f[2]['watermark_dropped_state_rows']>0 and sum(s['watermark_dropped_state_rows'] for s in b)==0)
    check('Fixture accepted and excluded window values',result_map(gold['fixture_business_rows'])==expected_fixture())
    files=sorted((ROOT/gold['snapshot_path']).glob('*.parquet'))
    check('Gold Parquet file fingerprints',bool(files) and {p.name:sha(p) for p in files}==gold['snapshot_files_sha256'])
    rows=[r for path in files for r in pq.ParquetFile(path).read().to_pylist()]
    ref=aggregate(source_rows(source,producer['first_source_row'],producer['last_source_row']))
    actual=result_map(rows)
    check('Unique exact five-minute windows and scopes',len(actual)==len(rows)==len(ref) and set(actual)==set(ref))
    check('Every window financial and quantity metric',actual==ref)
    check('Technical control exclusion',all(r['scope']!='__control__' for r in rows))
    check('Overall and regional window counts',sum(k[1]=='ALL' for k in actual)==gold['overall_windows'] and sum(k[1]!='ALL' for k in actual)==gold['regional_windows'])
    check('Overall and regional totals reconcile',totals(actual)==totals(actual,'REGIONS'))
    check('Gold and Silver financial and count reconciliation',totals(actual)==gold['metrics'] and all(totals(actual)[k]==v for k,v in qa['metrics'].items()))
    check('Original Silver snapshot unchanged',{p.name:sha(p) for p in (ROOT/silver['snapshot_path']).glob('*.parquet')}==silver['snapshot_files_sha256'])
    report=dict(project=15,phase=3,layer='gold',run_id=run,checks=checks,checks_passed=len(checks),checks_failed=0,overall_status='PASS',gold_report_sha256=sha(gp),metrics=totals(actual),overall_windows=gold['overall_windows'],regional_windows=gold['regional_windows'],fixture_accepted=3,fixture_too_late=1)
    dest=REPORTS/'gold_independent_qa.json';dest.write_text(json.dumps(report,indent=2),encoding='utf-8')
    print('\n===== INDEPENDENT GOLD QA SUMMARY =====')
    print('Checks passed:',len(checks),'| Checks failed: 0')
    print('Overall windows:',report['overall_windows'],'| Regional windows:',report['regional_windows'])
    print('Metrics:',report['metrics']);print('Report:',dest);print('===== INDEPENDENT GOLD QA: PASS =====')

if __name__=='__main__':main()
