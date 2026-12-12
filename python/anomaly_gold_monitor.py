"""Verify the initial completed Gold snapshot and publish monitoring scores/alerts."""
import argparse
import hashlib
import json
from collections import Counter
from pathlib import Path
from gold_reference import aggregate, source_rows, result_map, epoch, totals
from anomaly_detection import POLICY, grid, score_windows, publish

ROOT=Path(__file__).resolve().parents[1]
REPORTS=ROOT/'output/reports'
DEFAULT_RUN='df7d725150a94194a26ecd57c4e85771'

def read(p): return json.loads(p.read_text(encoding='utf-8-sig'))
def sha(p): return hashlib.sha256(p.read_bytes()).hexdigest()

def main():
    import pyarrow.parquet as pq
    p=argparse.ArgumentParser();p.add_argument('--run-id',default=DEFAULT_RUN);run=p.parse_args().run_id
    assert run==DEFAULT_RUN, 'This adapter is for the initial completed normal replay only'
    gp=REPORTS/f'gold_{run}.json'; qp=REPORTS/'gold_independent_qa.json'
    gold=read(gp); qa=read(qp); source=ROOT/'data/sales_transactions.csv'
    freeze=read(ROOT/'output/dataset_freeze_manifest.json'); producer=read(ROOT/'output/replays'/run/'producer_manifest.json')
    assert gold['overall_status']==qa['overall_status']==producer['status']=='PASS'
    assert gold['run_id']==qa['run_id']==producer['run_id']==run
    assert sha(gp)==qa['gold_report_sha256']
    assert sha(source)==freeze['source_sha256']==gold['source_sha256']==producer['source_sha256']
    assert (gold['window_seconds'],gold['watermark_seconds'])==(300,120)
    files=sorted((ROOT/gold['snapshot_path']).glob('*.parquet'))
    assert files and {f.name:sha(f) for f in files}==gold['snapshot_files_sha256']
    actual=result_map([r for f in files for r in pq.ParquetFile(f).read().to_pylist()])
    ref=source_rows(source,producer['first_source_row'],producer['last_source_row'])
    assert (producer['first_source_row'],producer['last_source_row'])==(1,100)
    assert actual==aggregate(ref) and totals(actual)==gold['metrics']==qa['metrics']
    assert gold['business_input_events']==len(ref)==100 and len(actual)==86
    times=[epoch(r['event_time']) for r in ref];assert times==sorted(times)
    start=min(times)//300*300; end=(max(times)//300+1)*300
    # All interior windows covered by the independently verified contiguous source slice.
    # The first and last windows may be partial; a flush control does not establish coverage.
    rows=list(grid(actual,start,end,min(times),max(times)))
    scores,alerts=score_windows(rows,run)
    status=Counter(s['status'] for s in scores); coverage=Counter(r['coverage'] for r in rows)
    payload=dict(run_id=run,policy=POLICY,source_sha256=sha(source),gold_report_sha256=sha(gp),
                 coverage_basis='Complete contiguous normal replay slice verified against frozen source; boundary windows unscored',
                 coverage_counts=dict(coverage),status_counts=dict(status),scores=scores,alerts=alerts,
                 overall_status='PASS')
    path=ROOT/'output/alerts'/run/'monitoring_snapshot.json'
    publish(path,payload)
    assert len(read(path)['scores'])==len(rows)*3
    print('===== GOLD ANOMALY MONITOR SUMMARY =====')
    print('Gold rows verified:',len(actual));print('Grid rows:',len(rows));print('Coverage:',dict(coverage))
    print('Score observations:',len(scores));print('Statuses:',dict(status));print('Alerts:',len(alerts))
    print('Policy: development only; held-out evaluation pending');print('Snapshot:',path)
    print('===== GOLD ANOMALY MONITOR: PASS =====')

if __name__=='__main__': main()
