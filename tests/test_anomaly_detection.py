import sys
import json
import hashlib
import tempfile
import unittest
from collections import Counter
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'python'))
from anomaly_detection import grid, score_windows, publish, POLICY
from gold_reference import aggregate, source_rows, totals, epoch


def row(i,n=20,value=200000,failed=0,coverage='OBSERVED'):
    return dict(window_start=i*300,window_end=(i+1)*300,scope='ALL',coverage=coverage,
                valid_orders=n,successful_value_paise=value,failed_orders=failed)


class DetectorTests(unittest.TestCase):
    def test_warmup_and_no_current_leakage(self):
        s,a=score_windows([row(i) for i in range(10)]+[row(10,value=600000)],'x')
        self.assertEqual(len(a),1);self.assertEqual(a[0]['baseline_value'],200000)
        self.assertEqual(a[0]['baseline_count'],10);self.assertEqual(a[0]['deviation_pct'],200)
        self.assertIsNone(a[0]['anomaly_score']);self.assertEqual(a[0]['detection_rule'],'ZERO_VARIANCE_DEVIATION')
        self.assertTrue(all(r['status']=='INSUFFICIENT_BASELINE_HISTORY' for r in s[:30]))

    def test_zero_orders_vs_unknown(self):
        rows=[row(i) for i in range(10)] + [row(10,n=0,value=0,coverage='CONFIRMED_ZERO')]
        _,a=score_windows(rows,'x');self.assertEqual({v['metric_name'] for v in a},{'valid_orders','successful_value_paise'})
        rows[-1]['coverage']='PARTIAL_OR_UNVERIFIED'
        s,a=score_windows(rows,'x');self.assertFalse(a);self.assertEqual(s[-1]['status'],'PARTIAL_OR_UNVERIFIED')

    def test_payment_guard(self):
        rows=[row(i,failed=1) for i in range(10)]+[row(10,n=2,failed=1)]
        s,a=score_windows(rows,'x');self.assertEqual(s[-1]['status'],'INSUFFICIENT_CURRENT_VOLUME')
        self.assertFalse(any(v['metric_name']=='payment_failure_rate_pct' for v in a))
        rows[-1]=row(10,failed=6)
        _,a=score_windows(rows,'x');self.assertEqual(len(a),1);self.assertEqual(a[0]['severity'],'CRITICAL')
        self.assertEqual(a[0]['absolute_deviation'],25)

    def test_future_does_not_change_past(self):
        rows=[row(i,value=200000+i*1000) for i in range(11)]
        s,_=score_windows(rows,'x');t,_=score_windows(rows+[row(11,value=999999)],'x')
        self.assertEqual(s,t[:len(s)])

    def test_bounded_history_and_reset(self):
        rows=[row(i) for i in range(30)] + [row(30,coverage='PARTIAL_OR_UNVERIFIED'),row(31)]
        s,_=score_windows(rows,'x');self.assertEqual(s[29*3]['baseline_count'],20);self.assertEqual(s[-3]['baseline_count'],0)

    def test_scope_isolation(self):
        r=[row(i) for i in range(10)];v=row(10,value=600000);v['scope']='North'
        s,a=score_windows(r+[v],'x');self.assertFalse(a);self.assertEqual(s[-2]['baseline_count'],0)

    def test_coverage_grid(self):
        g={(300,'ALL'):[1,1,0,1,100,100,0]}
        rows=list(grid(g,0,900,100,800));self.assertEqual(len(rows),18)
        self.assertEqual(Counter(r['coverage'] for r in rows),{'PARTIAL_OR_UNVERIFIED':12,'OBSERVED':1,'CONFIRMED_ZERO':5})
        self.assertEqual(next(r for r in rows if r['window_start']==0)['valid_orders'],None)
        self.assertTrue(all(r['coverage']=='PARTIAL_OR_UNVERIFIED' for r in grid(g,0,900,None,None)))

    def test_atomic_idempotence(self):
        rows=[row(i) for i in range(10)]+[row(10,value=600000)]
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'snapshot.json';s,a=score_windows(rows,'x')
            publish(p,dict(run_id='x',policy=POLICY,scores=s,alerts=a));first=json.loads(p.read_text())
            s,b=score_windows(rows,'x');publish(p,dict(run_id='x',policy=POLICY,scores=s,alerts=b))
            self.assertEqual(json.loads(p.read_text()),first);self.assertEqual(len(list(Path(d).iterdir())),1)
            self.assertNotEqual(score_windows(rows,'y')[1][0]['alert_id'],a[0]['alert_id'])

    def test_nonzero_variance(self):
        r=[row(i,value=200000+1000*(i%2)) for i in range(10)]+[row(10,value=600000)]
        _,a=score_windows(r,'x');self.assertEqual(len(a),1);self.assertGreater(a[0]['anomaly_score'],4);self.assertEqual(a[0]['severity'],'CRITICAL')

    def test_original_source(self):
        source=ROOT/'data/sales_transactions.csv'
        self.assertEqual(hashlib.sha256(source.read_bytes()).hexdigest(),'dba43ace7cac40937d03ac1af7824938d3b273004f77ff58a650c62cb8f88ce8')
        for count,expected in [(100,68469173),(15000,7411443002)]:
            ref=source_rows(source,1,count);g=aggregate(ref);self.assertEqual(totals(g)['successful_value_paise'],expected)
            t=[epoch(r['event_time']) for r in ref];rows=list(grid(g,min(t)//300*300,(max(t)//300+1)*300,min(t),max(t)))
            s,a=score_windows(rows,'reference');self.assertEqual(len(s),3*len(rows))
            print(f'Source {count}: Gold rows={len(g)}, grid={len(rows)}, scores={len(s)}, alerts={len(a)}, statuses={dict(Counter(v["status"] for v in s))}')

if __name__=='__main__': unittest.main(verbosity=2)
