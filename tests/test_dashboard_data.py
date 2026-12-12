"""Independent checks against the real, verified saved scenario exports."""
import sys
import unittest
import tempfile
import shutil
from pathlib import Path
from datetime import date
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'python'))
from dashboard_data import paths,load_bundle,signature,select,segment,kpis,display_alerts,METRICS,REGIONS,filter_interval,safe_ratio
from dashboard_charts import trend,bars

class DashboardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        before=signature(ROOT); cls.b=load_bundle(ROOT); assert before==signature(ROOT)
        cls.start=date(2026,10,1);cls.end=date(2026,10,5)
    def test_verified_counts(self):
        b=self.b
        self.assertEqual((len(b['silver']),len(b['gold']),len(b['scores']),len(b['alerts'])),(14934,6980,25920,290))
        self.assertEqual(kpis(b['silver']),dict(zip(METRICS,[14934,14097,837,24073,8080381015,7635854774,444526241])))
    def test_daily_reconciliation(self):
        full=kpis(self.b['silver']); daily=segment(self.b['silver'].assign(day=self.b['silver'].event_time.dt.date),'day')
        self.assertEqual(len(daily),5); self.assertEqual({m:int(daily[m].sum()) for m in METRICS},full)
    def test_scope_reconciliation(self):
        b=self.b; scopes=[select(b,self.start,self.end,r) for r in REGIONS]
        self.assertEqual({m:sum(x['kpis'][m] for x in scopes) for m in METRICS},kpis(b['silver']))
        self.assertTrue(all(x['alerts'].business_scope.eq(r).all() for r,x in zip(REGIONS,scopes)))
        overall=select(b,self.start,self.end,'ALL'); self.assertEqual(sum(len(x['alerts']) for x in scopes)+len(overall['alerts']),290)
    def test_date_and_empty(self):
        b=self.b; one=select(b,date(2026,10,4),date(2026,10,4),'ALL');self.assertTrue(one['silver'].event_time.dt.date.eq(date(2026,10,4)).all())
        empty=select(b,date(2026,10,6),date(2026,10,6),'ALL');self.assertEqual(empty['kpis']['valid_orders'],0);self.assertIsNone(safe_ratio(0,0));self.assertTrue(segment(empty['silver'],'region').empty);self.assertTrue(display_alerts(empty['alerts']).empty)
        with self.assertRaises(ValueError):select(b,self.end,self.start,'ALL')
    def test_segment_totals(self):
        b=self.b; full=kpis(b['silver'])
        for d in ('region','product_category','sales_channel','payment_method'):
            t=segment(b['silver'],d);self.assertEqual({m:int(t[m].sum()) for m in METRICS},full);self.assertAlmostEqual(t.contribution_pct.sum(),100)
    def test_alert_units(self):
        a=self.b['alerts']; shown=display_alerts(a).set_index('alert_id');raw=a.set_index('alert_id')
        self.assertEqual(len(shown),290)
        for ident,r in raw.iterrows():self.assertAlmostEqual(shown.loc[ident,'current_value'],r.current_value/(100 if r.metric_name=='successful_value_paise' else 1))
    def test_figures(self):
        d=select(self.b,self.start,self.end,'ALL')
        for name in ('valid_orders','successful_value_paise','payment_failure_rate_pct'):
            fig=trend(d['scores'],name,3.5);self.assertGreater(len(fig.to_json()),100)
        self.assertGreater(len(bars(segment(d['silver'],'region'),'region','successful_value_paise','Value',100).to_json()),100)
    def test_missing_and_tampered_artifacts(self):
        with tempfile.TemporaryDirectory() as tmp:
            dest=Path(tmp)
            with self.assertRaises(FileNotFoundError):load_bundle(dest)
            for p in paths(ROOT).values():
                q=dest/p.relative_to(ROOT);q.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(p,q)
            q=paths(dest)['silver']
            with q.open('ab') as handle:handle.write(b'\n')
            with self.assertRaisesRegex(ValueError,'silver CSV fingerprint mismatch'):load_bundle(dest)
    def test_heldout_population(self):
        m=self.b['phase']['heldout_metrics'];self.assertEqual(tuple(m[k] for k in ('tp','fp','fn_all','tn')),(5,17,7,1417));self.assertEqual(m['alerts'],22);self.assertEqual(sum(i['detected'] for i in m['incidents']),2)

if __name__=='__main__':unittest.main(verbosity=2)
