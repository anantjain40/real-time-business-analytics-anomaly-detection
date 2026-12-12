"""Chronological monitoring of finalized five-minute KPI snapshots (not Spark state)."""
import hashlib
import json
import os
import statistics
import uuid
from collections import defaultdict, deque
from datetime import datetime, timezone
from pathlib import Path

from gold_reference import METRICS, WINDOW_SECONDS

SCOPES = ('ALL', 'North', 'South', 'East', 'West', 'Central')
POLICY = dict(version='development-v1', history=20, min_history=10,
              z_threshold=3.0, critical_z=4.0, spike_pct=100.0,
              drop_pct=50.0, min_mean_orders=3.0, min_mean_value_paise=100000,
              min_payment_orders=10, min_failed_orders=3,
              payment_absolute_pct=20.0, payment_critical_pct=25.0,
              payment_delta_pp=10.0, variance_epsilon=1e-9)
METRIC_NAMES = ('valid_orders', 'successful_value_paise', 'payment_failure_rate_pct')


def utc(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat()


def grid(groups, start, end, covered_start, covered_end):
    """End is exclusive; only explicitly covered, finalized intervals can be scored.
    None coverage means unknown, not zero. Boundary aggregates are retained but not scored.
    Caller must independently establish completeness before supplying coverage.
    """
    assert start % 300 == end % 300 == 0 and start < end
    assert (covered_start is None) == (covered_end is None)
    if covered_start is not None:
        assert start <= covered_start <= covered_end <= end
    assert all(start <= k[0] < end and k[1] in SCOPES and k[0] % 300 == 0 for k in groups)
    for t in range(start, end, WINDOW_SECONDS):
        complete = covered_start is not None and covered_start <= t and t+300 <= covered_end
        for scope in SCOPES:
            vals = groups.get((t, scope))
            if complete:
                status = 'OBSERVED' if vals is not None else 'CONFIRMED_ZERO'
                if vals is None: vals = [0]*len(METRICS)
            else:
                status = 'PARTIAL_OR_UNVERIFIED'
            yield dict(window_start=t, window_end=t+300, scope=scope,
                       coverage=status, **(dict(zip(METRICS,vals)) if vals is not None else {m:None for m in METRICS}))


def score_windows(rows, run_id, policy=None):
    p = dict(POLICY if policy is None else policy)
    assert 2 <= p['min_history'] <= p['history']
    histories = defaultdict(lambda: deque(maxlen=p['history']))
    scores=[]; alerts=[]; seen=set()
    for row in sorted(rows,key=lambda r:(r['window_start'],r['scope'])):
        t=row['window_start']; scope=row['scope']; n=row['valid_orders']
        assert (t,scope) not in seen
        seen.add((t,scope))
        complete = row['coverage'] in ('OBSERVED','CONFIRMED_ZERO')
        values = dict(valid_orders=n,successful_value_paise=row['successful_value_paise'],
                      payment_failure_rate_pct=(100*row['failed_orders']/n if n else None))
        for metric in METRIC_NAMES:
            h=histories[(scope,metric)]; current=values[metric]
            # Missing/partial interval resets history; do not bridge unknown coverage.
            if not complete: h.clear()
            eligible=complete and current is not None and (metric!='payment_failure_rate_pct' or n>=p['min_payment_orders'])
            mean=statistics.mean(h) if len(h)>=p['min_history'] else None
            std=statistics.stdev(h) if mean is not None else None
            z=delta=dev=None; rule=None; severity=None; direction=None
            if not complete: status='PARTIAL_OR_UNVERIFIED'
            elif not eligible: status='INSUFFICIENT_CURRENT_VOLUME'
            elif mean is None: status='INSUFFICIENT_BASELINE_HISTORY'
            else:
                status='NORMAL'
                delta=current-mean
                dev=100*delta/abs(mean) if abs(mean)>p['variance_epsilon'] else None
                z=delta/std if std>p['variance_epsilon'] else None
                if metric=='payment_failure_rate_pct':
                    if row['failed_orders']>=p['min_failed_orders'] and delta>=p['payment_delta_pp']:
                        if current>=p['payment_absolute_pct']: rule='PAYMENT_ABSOLUTE_AND_DELTA'
                        elif z is not None and z>=p['z_threshold']: rule='PAYMENT_STATISTICAL_SPIKE'
                    if rule:
                        direction='SPIKE'; severity='CRITICAL' if current>=p['payment_critical_pct'] or (z is not None and z>=p['critical_z']) else 'WARNING'
                else:
                    minimum=p['min_mean_orders'] if metric=='valid_orders' else p['min_mean_value_paise']
                    drop=mean>=minimum and dev is not None and dev<=-p['drop_pct']
                    spike=metric=='successful_value_paise' and mean>=minimum and dev is not None and dev>=p['spike_pct']
                    if drop or spike:
                        direction='DROP' if drop else 'SPIKE'
                        signed_z=None if z is None else (-z if drop else z)
                        if signed_z is None: rule='ZERO_VARIANCE_DEVIATION'
                        elif signed_z>=p['z_threshold']: rule='Z_SCORE_AND_DEVIATION'
                        if rule: severity='CRITICAL' if signed_z is not None and signed_z>=p['critical_z'] else 'WARNING'
                        else: direction=None
                if rule: status='ALERT'
            score=dict(window_start=utc(t),window_end=utc(t+300),business_scope=scope,
                       metric_name=metric, current_value=current, baseline_value=mean, baseline_std=std,
                       baseline_count=len(h), deviation_pct=dev, absolute_deviation=delta,
                       anomaly_score=z, coverage=row['coverage'], order_count=n, status=status,
                       detection_rule=rule, alert_direction=direction, severity=severity,
                       metric_unit=('paise' if metric=='successful_value_paise' else 'percent' if metric=='payment_failure_rate_pct' else 'orders'))
            scores.append(score)
            if rule:
                identity=json.dumps([run_id,t,scope,metric,p['version']],separators=(',',':'))
                action={'valid_orders':'Check replay completeness, traffic and order intake; do not assume a commercial outage.',
                        'successful_value_paise':'Review order mix, pricing, promotions and ingestion completeness.',
                        'payment_failure_rate_pct':'Review payment method mix, gateway logs and recent configuration changes.'}[metric]
                alerts.append(dict(score,alert_id=hashlib.sha256(identity.encode()).hexdigest(),replay_run_id=run_id,
                                   alert_timestamp=datetime.now(timezone.utc).isoformat(), recommended_action=action,model_or_rule_version=p['version']))
            # Update only after scoring, including alerted observations. Payment history excludes low-volume windows.
            if eligible: h.append(current)
    assert len({a['alert_id'] for a in alerts})==len(alerts)
    return scores,alerts


def publish(path, payload):
    """Single-writer atomic JSON snapshot. Preserve alert creation timestamps on refresh."""
    path=Path(path); path.parent.mkdir(parents=True,exist_ok=True)
    if path.exists():
        old=json.loads(path.read_text(encoding='utf-8'))
        assert old['run_id']==payload['run_id'] and old['policy']==payload['policy']
        previous={a['alert_id']:a for a in old['alerts']}
        current={a['alert_id']:a for a in payload['alerts']}
        assert previous.keys()<=current.keys(), 'Existing finalized alert disappeared; use a new run/version for changed history'
        for key,a in previous.items():
            b=current[key]
            assert {k:v for k,v in a.items() if k!='alert_timestamp'}=={k:v for k,v in b.items() if k!='alert_timestamp'}, 'Existing alert changed'
            b['alert_timestamp']=a['alert_timestamp']
    tmp=path.with_name(path.name+'.'+uuid.uuid4().hex+'.tmp')
    try:
        with tmp.open('x',encoding='utf-8') as f:
            json.dump(payload,f,indent=2,allow_nan=False); f.flush(); os.fsync(f.fileno())
        os.replace(tmp,path)
    finally:
        if tmp.exists(): tmp.unlink()
