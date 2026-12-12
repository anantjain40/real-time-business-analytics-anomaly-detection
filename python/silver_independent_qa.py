"""Independent Windows verification, with no Spark installation required."""
import argparse
import base64
import hashlib
import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT/'output/reports'
DEFAULT_RUN = 'df7d725150a94194a26ecd57c4e85771'


def read(path):
    return json.loads(path.read_text(encoding='utf-8-sig'))


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def jsonl(path):
    return [json.loads(line) for line in path.read_text(encoding='utf-8').splitlines() if line.strip()]


def utc(dt):
    if isinstance(dt,str):
        dt = datetime.fromisoformat(dt.replace('Z','+00:00'))
    return (dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--run-id',default=DEFAULT_RUN)
    run = parser.parse_args().run_id
    checks = {}
    def check(name,condition):
        checks[name] = 'PASS' if condition else 'FAIL'
        print(f'{len(checks):02d}. {name:<54} | {checks[name]}')
        assert condition,name
    path = REPORTS/f'silver_{run}.json'
    silver = read(path)
    bronze_path = REPORTS/f'bronze_{run}.json'
    bronze = read(bronze_path)
    bqa = read(REPORTS/'bronze_independent_qa.json')
    freeze = read(ROOT/'output/dataset_freeze_manifest.json')
    check('Silver and Bronze report identity',silver['overall_status']==bronze['overall_status']==bqa['overall_status']=='PASS' and silver['run_id']==bronze['run_id']==bqa['run_id']==run and silver['bronze_report_sha256']==sha(bronze_path) and silver['bronze_independent_qa_sha256']==sha(REPORTS/'bronze_independent_qa.json'))
    check('Frozen source unchanged',sha(ROOT/'data/sales_transactions.csv')==freeze['source_sha256']==silver['source_sha256'])
    n = silver['normal']; f = silver['fixture']
    check('Normal stream accounting',(n['input_rows'],n['valid_before_dedup'],n['silver_rows'],n['duplicate_rows'],n['invalid_rows'])==(100,100,100,0,0))
    check('Reliability fixture accounting',(f['input_rows'],f['valid_before_dedup'],f['silver_rows'],f['duplicate_rows'],f['invalid_rows'])==(9,3,2,1,6))
    check('Four query checkpoints and input counts',all(st[stage]['commits'] and st[stage]['input_rows']==st['input_rows'] for st in (n,f) for stage in ('validation','deduplication')))
    check('Stateful deduplication evidence',all(any(p.get('stateOperators') for p in st['deduplication']['progress']) for st in (n,f)))
    snap = ROOT/silver['snapshot_path']
    files = sorted(snap.glob('*.parquet'))
    check('Silver Parquet file fingerprints',bool(files) and {p.name:sha(p) for p in files}==silver['snapshot_files_sha256'])
    rows = [r for p in files for r in pq.ParquetFile(p).read().to_pylist()]
    check('Independent Silver Parquet record count',len(rows)==100)
    events = {r['event_id']:r for r in jsonl(ROOT/'output/replays'/run/'verified_events.jsonl')}
    check('Unique event and order identity',len(events)==len({r['event_id'] for r in rows})==len({r['order_id'] for r in rows})==100 and set(events)=={r['event_id'] for r in rows})
    producer = read(ROOT/'output/replays'/run/'producer_manifest.json')
    receipts = {(r['partition'],r['offset']):r for r in producer['receipts']}
    check('Kafka positions retained',len(receipts)==100 and set(receipts)=={(r['partition'],r['offset']) for r in rows})
    expected_columns = set(next(iter(events.values()))) | {'topic','partition','offset','kafka_timestamp','ingested_at_utc','payload_sha256','event_time','producer_time_utc','unit_price_paise','discount_paise','order_value_paise'}
    check('Complete Silver schema',len(expected_columns)==30 and all(set(r)==expected_columns for r in rows))
    check('All original 19 event fields match',all(all(r[k]==v for k,v in events[r['event_id']].items()) and len(events[r['event_id']])==19 for r in rows))
    check('Original payload fingerprints retained',all(r['payload_sha256']==receipts[(r['partition'],r['offset'])]['payload_sha256'] and r['event_id']==receipts[(r['partition'],r['offset'])]['event_id'] and r['topic']=='sales-events' for r in rows))
    check('Event and producer timestamp transformation',all(utc(r['event_time'])==utc(r['event_timestamp']) and utc(r['producer_time_utc'])==utc(r['producer_timestamp_utc']) for r in rows))
    mapping = {'unit_price_inr':'unit_price_paise','discount_amount_inr':'discount_paise','order_value_inr':'order_value_paise'}
    check('Exact currency conversions and order arithmetic',all(all(type(r[dst]) is int and Decimal(r[src])*100==r[dst] for src,dst in mapping.items()) and r['quantity']*r['unit_price_paise']-r['discount_paise']==r['order_value_paise'] for r in rows))
    actual = {'valid_orders':len(rows),'successful_orders':sum(r['payment_status']=='Successful' for r in rows),'failed_orders':sum(r['payment_status']=='Failed' for r in rows),'successful_value_paise':sum(r['order_value_paise'] for r in rows if r['payment_status']=='Successful'),'failed_value_paise':sum(r['order_value_paise'] for r in rows if r['payment_status']=='Failed'),'ordered_quantity':sum(r['quantity'] for r in rows)}
    check('Independent financial and quantity reconciliation',actual==silver['metrics'] and actual['valid_orders']==bqa['verified_rows'] and all(actual[k]==bqa[k] for k in actual if k!='valid_orders'))
    q = ROOT/silver['quarantine_path']; fq = ROOT/silver['fixture_quarantine_path']
    check('Normal quarantine intentionally empty',sha(q)==silver['quarantine_sha256'] and jsonl(q)==[])
    bad = jsonl(fq); reasons = silver['fixture_expected_reasons']
    check('Six fixture quarantine records and reasons',sha(fq)==silver['fixture_quarantine_sha256'] and len(bad)==6 and {str(r['offset']) for r in bad}==set(reasons) and all(reasons[str(r['offset'])] in r['reasons'] for r in bad))
    check('Fixture invalid payload bytes preserved',all(hashlib.sha256(base64.b64decode(r['raw_payload_base64'],validate=True)).hexdigest()==r['payload_sha256'] for r in bad))
    check('Original Bronze snapshot unchanged',{p.name:sha(p) for p in (ROOT/bronze['snapshot_path']).glob('*.parquet')}==bronze['snapshot_files_sha256'])
    result = {'project':15,'phase':3,'layer':'silver','run_id':run,'checks':checks,'checks_passed':len(checks),'checks_failed':0,'metrics':actual,'silver_report_sha256':sha(path),'fixture_invalid':6,'fixture_duplicates':1,'overall_status':'PASS'}
    dest = REPORTS/'silver_independent_qa.json'
    dest.write_text(json.dumps(result,indent=2),encoding='utf-8')
    print('\n===== INDEPENDENT SILVER QA SUMMARY =====')
    print('Checks passed:',len(checks),'| Checks failed: 0')
    print('Actual Silver metrics:',actual)
    print('Fixture: 9 raw / 2 unique / 1 duplicate / 6 quarantined')
    print('Report:',dest)
    print('===== INDEPENDENT SILVER QA: PASS =====')

if __name__=='__main__':
    main()
