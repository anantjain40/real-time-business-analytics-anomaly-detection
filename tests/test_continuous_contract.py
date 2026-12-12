import sys,unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'python'))
from continuous_contract import *
from anomaly_detection import POLICY
class TestContinuous(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.by=templates();cls.cfg=dict(run_id='a'*32,start_offset=100,event_start=epoch('2026-12-12T00:00:00Z'),policy={**POLICY,'version':'frozen-v1','z_threshold':3.5})
        cls.domains={k:sorted({x['event'][k] for v in cls.by.values() for x in v}) for k in ('region','payment_status','payment_method','sales_channel','product_category')}
        cls.records=[];cls.normal=[]
        for i in range(2500):
            e=event_at(i,cls.cfg,cls.by,utc(cls.cfg['event_start']));raw=encode(e);key=e['order_id'].encode();r=(100+i,key,raw);cls.records.append(r);cls.normal.append(decode(r,i,cls.cfg,cls.by,cls.domains))
    def test_incremental_full_reference_and_retention(self):
        s=empty(self.cfg)
        for j,i in enumerate(range(0,len(self.records),37)):
            batch=self.records[i:i+37];s=advance(s,batch,j,self.cfg,self.by,self.domains);self.assertIs(advance(s,batch,j,self.cfg,self.by,self.domains),s)
        g=aggregate(self.normal);self.assertEqual(s['metrics'],totals(g));first=self.cfg['event_start'];final=s['last_finalized'];complete={k:v for k,v in g.items() if k[0]<=final}
        _,alerts=score_windows(grid(complete,first,final+300,first,final+300),self.cfg['run_id'],self.cfg['policy'])
        self.assertEqual(s['alert_count'],len(alerts));self.assertGreater(len(alerts),0)
        self.assertEqual(s['finalized_gold_count'],len(complete));self.assertLessEqual(len(s['groups']),6*(KEEP+2));self.assertEqual({a['alert_id'] for a in s['recent_alerts']},{a['alert_id'] for a in alerts if epoch(a['window_start'])>=final-(KEEP-1)*300});print('2500 events:',s['finalized_gold_count'],'finalized Gold,',s['alert_count'],'alerts,',len(s['groups']),'retained groups')
    def test_gap_tamper_retry(self):
        s=empty(self.cfg)
        with self.assertRaises(AssertionError):advance(s,self.records[1:3],0,self.cfg,self.by,self.domains)
        o,k,v=self.records[0];e=json.loads(v);e['payment_status']='Failed' if e['payment_status']=='Successful' else 'Successful'
        with self.assertRaises(AssertionError):advance(s,[(o,k,encode(e))],0,self.cfg,self.by,self.domains)
        s=advance(s,self.records[:5],0,self.cfg,self.by,self.domains)
        with self.assertRaises(AssertionError):advance(s,self.records[:4],0,self.cfg,self.by,self.domains)
    def test_warmup_and_alerts(self):
        s=empty(self.cfg)
        for j,i in enumerate(range(0,600,25)):s=advance(s,self.records[i:i+25],j,self.cfg,self.by,self.domains)
        self.assertGreater(s['alert_count'],0);self.assertTrue(any(a['metric_name']=='payment_failure_rate_pct' for a in s['recent_alerts']));self.assertTrue(any(a['metric_name']=='successful_value_paise' for a in s['recent_alerts']))
    def test_unique_ids(self):
        self.assertEqual(len({r['event_id'] for r in self.normal}),2500)
        self.assertEqual(event_at(LIMIT-1,self.cfg,self.by,utc(self.cfg['event_start']))['event_id'],'EVT-999999')
        with self.assertRaises(AssertionError):event_at(LIMIT,self.cfg,self.by,utc(self.cfg['event_start']))
if __name__=='__main__':unittest.main(verbosity=2)
