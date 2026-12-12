"""Validate the scenario plan, frozen selection and saved held-out metrics."""
import csv
import json
import sys
import unittest
from collections import Counter
from pathlib import Path
from decimal import Decimal

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'python'))
import anomaly_evaluation as e
from silver_validation import classify_payload
from gold_reference import aggregate, totals

class EvaluationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source=e.source(); cls.plan=e.scenarios('development')+e.scenarios('heldout')
        cls.rows,cls.counts=e.inject(cls.source,cls.plan)
    def test_source_preserved_and_repeatable(self):
        self.assertEqual(e.sha(e.SOURCE),e.SOURCE_HASH)
        self.assertEqual(e.inject(self.source,self.plan),(self.rows,self.counts))
        self.assertEqual(len(self.rows),14934)
    def test_scenario_boundaries_and_labels(self):
        self.assertEqual(len(e.labels(e.scenarios('development'))),12)
        self.assertEqual(len(e.labels(e.scenarios('heldout'))),12)
        self.assertFalse(e.labels(e.scenarios('development')).keys() & e.labels(e.scenarios('heldout')).keys())
        self.assertTrue(all(s['start']%300==s['end']%300==0 for s in self.plan))
    def test_actual_event_contract(self):
        domains={k:sorted({r[k] for r in self.source}) for k in ('region','product_category','sales_channel','payment_method','payment_status')}
        for i,r in self.rows:
            v=dict(r,quantity=int(r['quantity']),source_row_number=i,replay_run_id='test-run',schema_version='1.0',replay_mode='anomaly',producer_timestamp_utc='2026-12-12T00:00:00Z')
            errors,normalized=classify_payload(json.dumps(v).encode(),r['order_id'].encode(),'test-run',domains)
            self.assertFalse(errors,(i,errors)); self.assertIsNotNone(normalized)
            self.assertEqual(r['event_id'],self.source[i-1]['event_id'])
    def test_saved_evaluation(self):
        f=e.read(e.OUT/'anomaly_policy_freeze.json'); m=e.read(e.OUT/'heldout_anomaly_evaluation.json'); p=e.read(e.OUT/'anomaly_injection_manifest.json')
        self.assertEqual(e.sha(e.OUT/'anomaly_policy_freeze.json'),m['policy_freeze_sha256'])
        self.assertEqual(f['code_sha256'],e.receipt()); self.assertEqual(f['policy'],m['policy'])
        self.assertFalse(f['heldout_labels_used_for_selection'])
        self.assertEqual((f['policy']['history'],f['policy']['z_threshold']),(20,3.5))
        a=m['metrics']; self.assertEqual((a['tp'],a['fp'],a['fn_all'],a['tn']),(5,17,7,1417))
        self.assertEqual(a['eligible'],a['tp']+a['fp']+a['fn_eligible']+a['tn'])
        self.assertEqual(a['labelled'],a['tp']+a['fn_all'])
        self.assertEqual(a['alerts'],a['tp']+a['fp']); self.assertEqual(a['duplicate_alerts'],0)
        with (e.OUT/'heldout_window_scores.csv').open(encoding='utf-8',newline='') as h:
            counts=Counter(r['outcome'] for r in csv.DictReader(h))
        self.assertEqual(counts,{'TP':5,'FP':17,'FN':7,'TN':1417,'UNSCORED':282})
        self.assertEqual(e.sha(e.OUT/'scenario_replay_plan.jsonl'),p['replay_plan_sha256'])
        with (e.OUT/'scenario_replay_plan.jsonl').open(encoding='utf-8') as h:
            plan=[json.loads(line) for line in h]
        self.assertEqual(plan,[dict(source_row_number=i,event=r) for i,r in self.rows])
        self.assertEqual(totals(aggregate(e.normalize(r) for _,r in self.rows)),m['reference_kpis'])
        self.assertEqual(e.sha(e.SOURCE),e.SOURCE_HASH)

if __name__=='__main__': unittest.main(verbosity=2)
