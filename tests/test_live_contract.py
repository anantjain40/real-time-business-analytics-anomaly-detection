import base64,csv,sys,tempfile,unittest
from pathlib import Path
from datetime import datetime,timezone
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'python'))
from live_contract import *
from anomaly_evaluation import inject,scenarios,source,SOURCE
from anomaly_detection import POLICY
from scenario_contract import encode

class LiveTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        rows=source();raw,_=inject(rows,scenarios('development')+scenarios('heldout'))
        cls.items=select_plan([dict(source_row_number=i,event=r) for i,r in raw]);cls.policy=dict(POLICY,version='frozen-v1',z_threshold=3.5)
        cls.domains={k:sorted({r[k] for r in rows}) for k in ('region','product_category','sales_channel','payment_method','payment_status')}
        cls.cfg=dict(run_id='a'*32,policy=cls.policy,planned=527,topic=TOPIC,partition=PARTITION,start_offset=100)
        cls.records=[]
        for i,item in enumerate(cls.items):
            e=make_event(item,cls.cfg['run_id'],'2026-12-12T00:00:00+00:00');raw=encode(e);key=e['order_id'].encode()
            cls.records.append(dict(topic=TOPIC,partition=PARTITION,offset=100+i,raw_b64=base64.b64encode(raw).decode(),key_b64=base64.b64encode(key).decode(),payload_sha256=digest(raw),kafka_timestamp_utc='2026-12-12T00:00:00',collected_at_utc='2026-12-12T00:00:01+00:00'))
    def test_full(self):
        s=calculate(self.records,self.cfg,self.items,self.domains)
        self.assertEqual(s['metrics'],dict(zip(METRICS,[527,499,28,841,401215278,390218551,10996727])))
        self.assertEqual((len(s['gold']),len(s['alerts'])),(178,11))
    def test_incremental_and_retry(self):
        with tempfile.TemporaryDirectory() as d:
            folder=Path(d); previous=set()
            for i,start in enumerate(range(0,527,25)):
                b=self.records[start:start+25];s=persist(folder,self.cfg,self.items,self.domains,i,b);ids={a['alert_id'] for a in s['alerts']};self.assertTrue(previous<=ids);previous=ids
                before=sha(folder/'snapshot.json');persist(folder,self.cfg,self.items,self.domains,i,b);self.assertEqual(before,sha(folder/'snapshot.json'))
            self.assertEqual(s['received'],527);self.assertEqual(len(previous),11);self.assertEqual(len(list((folder/'generations').glob('*.json'))),22)
    def test_reject_gap_and_tampering(self):
        with self.assertRaises(AssertionError):decode_records(self.records[1:3],self.cfg,self.items,self.domains)
        bad=dict(self.records[0],payload_sha256='0'*64)
        with self.assertRaises(AssertionError):decode_records([bad],self.cfg,self.items,self.domains)
    def test_partial_not_scored(self):
        s=calculate(self.records[:1],self.cfg,self.items,self.domains);self.assertEqual(s['gold'],[]);self.assertEqual(s['alerts'],[])
if __name__=='__main__':unittest.main(verbosity=2)
