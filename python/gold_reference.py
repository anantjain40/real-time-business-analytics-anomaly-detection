"""Independent exact-integer reference for the five-minute Gold contract."""
import csv
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

WINDOW_SECONDS = 300
WATERMARK_SECONDS = 120
METRICS = ('valid_orders','successful_orders','failed_orders','ordered_quantity',
           'total_order_value_paise','successful_value_paise','failed_value_paise')


def epoch(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace('Z','+00:00'))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return int(value.timestamp())


def window_start(value):
    t = epoch(value)
    return t - t % WINDOW_SECONDS


def source_rows(path, first, last):
    with Path(path).open(encoding='utf-8', newline='') as f:
        rows = list(csv.DictReader(f))[first-1:last]
    assert len(rows) == last-first+1
    return [dict(event_id=r['event_id'], event_time=r['event_timestamp'],region=r['region'],
                 payment_status=r['payment_status'],quantity=int(r['quantity']),
                 order_value_paise=int(Decimal(r['order_value_inr'])*100)) for r in rows]


def aggregate(rows):
    groups = {}
    for r in rows:
        start = window_start(r['event_time'])
        v = r['order_value_paise']; q = r['quantity']
        success = r['payment_status']=='Successful'
        assert r['payment_status'] in ('Successful','Failed')
        assert r['region'] not in ('ALL','__control__')
        for scope in ('ALL',r['region']):
            key = (start,scope)
            vals = groups.setdefault(key,[0]*len(METRICS))
            delta = (1,int(success),int(not success),q,v,v if success else 0,0 if success else v)
            for i,n in enumerate(delta): vals[i]+=n
    return groups


def result_map(rows):
    result = {}
    for row in rows:
        start = epoch(row['window_start']); end = epoch(row['window_end'])
        assert end-start == WINDOW_SECONDS and start % WINDOW_SECONDS == 0
        key = (start,row['scope'])
        assert key not in result, ('duplicate window',key)
        vals = [row[m] for m in METRICS]
        assert all(type(v) is int and v>=0 for v in vals)
        assert vals[0]==vals[1]+vals[2] and vals[4]==vals[5]+vals[6]
        result[key]=vals
    return result


def totals(groups, scope='ALL'):
    return dict(zip(METRICS,[sum(v[i] for k,v in groups.items() if (k[1]=='ALL')==(scope=='ALL')) for i in range(len(METRICS))]))


def fixture_rows():
    def row(id, stamp, region, value, status='Successful'):
        return dict(event_id=id,event_time='2026-10-01T'+stamp+'Z',region=region,
                    payment_status=status,quantity=1,order_value_paise=value)
    return [row('fixture-a','10:00:10','North',10000),row('fixture-b','10:01:10','South',20000,'Failed'),
            row('fixture-too-late','10:00:30','North',99900),row('fixture-in-tolerance','10:09:30','North',30000)]


def expected_fixture():
    r=fixture_rows()
    return aggregate([r[0],r[1],r[3]])
