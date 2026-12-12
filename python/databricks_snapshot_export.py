"""Export a verified, bounded Phase 3 snapshot for Unity Catalog upload."""
import base64
import csv
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
RUN = '7d5812a65dcf4f8b9463295b79d0ac0a'
SEP = '\x1f'
METRICS = ('valid_orders','successful_orders','failed_orders','ordered_quantity','total_order_value_paise','successful_value_paise','failed_value_paise')
EXPECTED = dict(zip(METRICS,(14934,14097,837,24073,8080381015,7635854774,444526241)))
COLS = {
 'bronze': ('topic','partition','offset','kafka_timestamp','kafka_timestamp_type','message_key_base64','raw_value_base64','payload_sha256','ingested_at_utc'),
 'silver': ('topic','partition','offset','kafka_timestamp','ingested_at_utc','payload_sha256','event_id','order_id','event_timestamp','customer_id','product_id','product_category','region','sales_channel','quantity','unit_price_inr','discount_amount_inr','payment_method','payment_status','order_value_inr','replay_run_id','producer_timestamp_utc','schema_version','replay_mode','source_row_number','event_time','producer_time_utc','unit_price_paise','discount_paise','order_value_paise'),
 'gold': ('window_start','window_end','scope')+METRICS,
}
COUNTS = {'bronze':14937,'silver':14934,'gold':6980}

def digest(b): return hashlib.sha256(b).hexdigest()
def sha(p): return digest(p.read_bytes())
def read(p): return json.loads(p.read_text(encoding='utf-8-sig'))

def scalar(x):
    if isinstance(x, datetime):
        if x.tzinfo is None: x=x.replace(tzinfo=timezone.utc)
        return x.astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00','Z')
    assert isinstance(x,(int,str)) and not isinstance(x,bool), (type(x),x)
    s=str(x); assert s and SEP not in s and '\n' not in s and '\r' not in s
    return s

def row_values(layer,row):
    r=dict(row)
    if layer=='bronze':
        raw=bytes(r['raw_value']); key=bytes(r['message_key'])
        assert digest(raw)==r['payload_sha256'] and raw.decode('utf-8')==r['raw_json']
        r['raw_value_base64']=base64.b64encode(raw).decode('ascii')
        r['message_key_base64']=base64.b64encode(key).decode('ascii')
    return [scalar(r[c]) for c in COLS[layer]]

def write_layer(path,layer,rows):
    hashes=[]
    with path.open('x',encoding='utf-8',newline='') as h:
        w=csv.writer(h,lineterminator='\n'); w.writerow([*COLS[layer],'row_sha256'])
        for row in rows:
            vals=row_values(layer,row); d=digest(SEP.join(vals).encode('utf-8')); hashes.append(d);w.writerow([*vals,d])
    # Verify the actual written CSV, not just the in-memory records.
    with path.open(encoding='utf-8',newline='') as h:
        reader=csv.reader(h); assert next(reader)==[*COLS[layer],'row_sha256']
        actual=[]
        for row in reader:
            assert len(row)==len(COLS[layer])+1
            assert digest(SEP.join(row[:-1]).encode('utf-8'))==row[-1]
            actual.append(row[-1])
    assert actual==hashes
    return dict(layer=layer,rows=len(hashes),rowset_sha256=digest(''.join(sorted(hashes)).encode('ascii')),file_sha256=sha(path))

def main():
    import pyarrow.parquet as pq
    out=ROOT/'output'; phase=read(out/'phase3_completion_report.json')
    pipeline=out/'scenario_runs'/RUN/'scenario_pipeline.json'; r=read(pipeline)
    assert phase['overall_status']==r['overall_status']=='PASS' and phase['run_id']==r['run_id']==RUN
    assert sha(pipeline)==phase['scenario_pipeline_sha256']
    assert sha(ROOT/'data/sales_transactions.csv')==phase['source_sha256']==r['source_sha256']
    assert sha(out/'evaluation/anomaly_policy_freeze.json')==phase['policy_sha256']==r['policy_sha256']
    assert phase['business_metrics']==r['metrics']==EXPECTED
    dest=out/'databricks_upload'/RUN
    assert not dest.exists(), f'Existing export: {dest}; preserve it and inspect before regenerating.'
    dest.parent.mkdir(parents=True,exist_ok=True)
    with TemporaryDirectory(dir=dest.parent) as tmp:
        stage=Path(tmp)/'ready';stage.mkdir(); specs=[]; totals=None
        for layer in COLS:
            spec=r['snapshots'][layer]; folder=ROOT/spec['path']; files=sorted(folder.glob('*.parquet'))
            assert files and {p.name:sha(p) for p in files}==spec['files']
            rows=[row for p in files for row in pq.ParquetFile(p).read().to_pylist()]
            assert len(rows)==COUNTS[layer]
            if layer=='gold':
                totals={m:sum(row[m] for row in rows if row['scope']=='ALL') for m in METRICS}
                assert totals==EXPECTED
                assert {m:sum(row[m] for row in rows if row['scope']!='ALL') for m in METRICS}==EXPECTED
            if layer=='silver':
                assert len({row['event_id'] for row in rows})==len(rows)
            s=write_layer(stage/f'{layer}.csv',layer,rows); specs.append(s)
            print(f"{layer}: {s['rows']} rows | rowset SHA-256: {s['rowset_sha256']} | PASS")
        with (stage/'snapshot_manifest.csv').open('x',encoding='utf-8',newline='') as h:
            w=csv.DictWriter(h,fieldnames=['layer','rows','rowset_sha256','file_sha256'],lineterminator='\n');w.writeheader();w.writerows(specs)
        report=dict(run_id=RUN,overall_status='PASS',phase3_report_sha256=sha(out/'phase3_completion_report.json'),scenario_pipeline_sha256=sha(pipeline),source_sha256=phase['source_sha256'],policy_sha256=phase['policy_sha256'],business_metrics=totals,files=specs,manifest_sha256=sha(stage/'snapshot_manifest.csv'),notes='Derived CSV transfer of committed snapshots; Bronze raw_json is reconstructed from original binary bytes in Databricks.')
        (stage/'local_export_report.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
        stage.rename(dest)
    print('Upload folder:',dest)
    print('Manifest SHA-256:',report['manifest_sha256'])
    print('===== DATABRICKS SNAPSHOT EXPORT: PASS =====')

if __name__=='__main__': main()
