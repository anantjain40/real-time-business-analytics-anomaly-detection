"""Project 15 — read-only saved replay dashboard; no broker or Spark side effects."""
import sys
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter
import streamlit as st
import pandas as pd
ROOT=Path(__file__).resolve().parent
sys.path.insert(0,str(ROOT/'python'))
from dashboard_data import load_bundle,signature,select,segment,safe_ratio,display_alerts,REGIONS,LABELS
from dashboard_charts import trend,bars

st.set_page_config(page_title='Business Intelligence Command Center',layout='wide')
st.markdown('''<style>.stApp{background:#faf7ed;color:#28382f}[data-testid="stMetric"]{background:#fffdf7;border:1px solid #d8cfb4;border-radius:12px;padding:14px}[data-testid="stMetricValue"]{color:#285943} h1,h2,h3{color:#285943}</style>''',unsafe_allow_html=True)
st.title('Business Intelligence Command Center')
st.caption('PROJECT 15  /  KAFKA · SPARK · DELTA LAKE · ANOMALY INTELLIGENCE')
st.info('SAVED DEMONSTRATION — verified historical synthetic replay. No live Kafka or Spark connectivity is asserted. The app polls saved output metadata every five seconds; it does not start services.')

@st.cache_data(show_spinner=False)
def cached_bundle(sig):
    result=load_bundle(ROOT)
    if signature(ROOT)!=sig: raise ValueError('Output changed during read; retry on next refresh')
    return result

def inr(paise): return f'₹{paise/100:,.2f}'
def pct(x):return 'N/A' if x is None else f'{x*100:.2f}%'

def metrics_cards(k,alerts):
    cells=st.columns(3)
    cells[0].metric('Successful transaction value',inr(k['successful_value_paise']))
    cells[1].metric('Valid unique orders',f"{k['valid_orders']:,}")
    cells[2].metric('Payment failure rate',pct(safe_ratio(k['failed_orders'],k['valid_orders'])))
    cells=st.columns(3)
    cells[0].metric('Successful orders',f"{k['successful_orders']:,}")
    aov=safe_ratio(k['successful_value_paise'],k['successful_orders']);cells[1].metric('Successful-order AOV','N/A' if aov is None else inr(aov))
    cells[2].metric('Alerts (selected scope)',f'{len(alerts):,}')

def segment_view(df,dim):
    table=segment(df,dim)
    st.plotly_chart(bars(table,dim,'successful_value_paise','Successful value by '+dim.replace('_',' ')+' (₹)',100),use_container_width=True,key='bar_'+dim)
    shown=table[[dim,'valid_orders','successful_orders','failed_orders','successful_value_paise','failure_pct','contribution_pct']].copy()
    shown['successful_value_paise']=shown['successful_value_paise']/100
    st.dataframe(shown.rename(columns={'successful_value_paise':'Successful value (INR)','failure_pct':'Failure rate (%)','contribution_pct':'Value share (%)'}),hide_index=True,use_container_width=True)

@st.fragment(run_every='5s')
def dashboard():
    try: b=cached_bundle(signature(ROOT))
    except (OSError,ValueError,KeyError,TypeError,AssertionError) as e:
        st.error(f'No verified snapshot available: {e}');st.caption('Preserve existing artifacts; resolve the integrity or availability error before using any figures.');return
    phase=b['phase']; pipeline=b['pipeline']; df=b['silver']; lo=df.event_time.min().date(); hi=df.event_time.max().date()
    now=datetime.now(timezone.utc); completed=pd.Timestamp(pipeline['completed_at_utc']); age=(now-completed.to_pydatetime()).total_seconds()
    st.caption(f"Replay {phase['run_id']} · latest verified pipeline: {pipeline['completed_at_utc']} · last event: {df.event_time.max()} · last Gold window end: {b['gold'].window_end.max()} · checked: {now.isoformat(timespec='seconds')}")
    st.caption(f'Saved pipeline completion age: {age/3600:.2f} hours (wall clock; not live freshness)' if age>=0 else 'Pipeline timestamp is ahead of local clock; freshness unavailable.')
    filters=st.columns(3); start=filters[0].date_input('Start date (UTC)',lo,min_value=lo,max_value=hi); end=filters[1].date_input('End date (UTC, inclusive)',hi,min_value=lo,max_value=hi); scope=filters[2].selectbox('Business scope',['ALL',*REGIONS])
    if start>end:st.warning('Start date must precede or equal end date.');return
    selected=select(b,start,end,scope); sales=selected['silver']; alerts=selected['alerts']; scores=selected['scores']; k=selected['kpis']
    st.caption('Business filters apply to the selected period and scope. Pipeline quality, evaluation and cloud reconciliation below refer to the full verified run.')
    metrics_cards(k,alerts)
    if sales.empty:st.warning('No transactions in the selected interval and scope.')
    tab=st.tabs(['Executive overview','KPI trends','Regional performance','Product & channel','Alert center','Pipeline & quality','Evaluation & investigation'])
    with tab[0]:
        st.subheader('Executive overview'); c=st.columns(3)
        c[0].metric('Total order value',inr(k['total_order_value_paise']));c[1].metric('Failed-payment order value',inr(k['failed_value_paise']));c[2].metric('Ordered quantity',f"{k['ordered_quantity']:,}")
        st.caption('Failed-payment order value is transaction exposure, not a confirmed financial loss. Successful transaction value is a revenue proxy, not audited revenue.')
        daily=sales.assign(day=sales.event_time.dt.strftime('%Y-%m-%d')); segment_view(daily,'day')
        st.write('Latest verified pipeline result: PASS. Current Kafka/Spark process state: not measured. All-scope full-run alert count:',phase['all_scope_alerts'])
        st.caption('Saved event data ends in October 2026. Refreshing the interface does not make historical data live.')
    with tab[1]:
        metric=st.selectbox('KPI trend',list(LABELS),format_func=LABELS.get)
        st.plotly_chart(trend(scores,metric,b['evaluation']['policy']['z_threshold']),use_container_width=True,key='trend')
        st.caption('Five-minute event-time windows. Partial boundary windows are not scored. Statistical bands are illustrative rolling mean ± Z × sample standard deviation (lower clipped to zero); actual alerts also use deviation and volume safeguards. Payment rate uses separate rules.')
        st.dataframe(pd.DataFrame(Counter(scores.status).items(),columns=['Score status','Count']),hide_index=True)
    with tab[2]:
        st.subheader('Regional contribution'); segment_view(sales,'region')
        regional=b['alerts']; regional=regional.loc[regional.business_scope.ne('ALL')]
        regional=regional.loc[(regional.window_start.dt.date>=start)&(regional.window_start.dt.date<=end)]
        if scope!='ALL':regional=regional.loc[regional.business_scope.eq(scope)]
        st.dataframe(regional.groupby(['business_scope','severity']).size().rename('Alerts').reset_index(),hide_index=True)
        st.caption('Regional alerts are diagnostic; the held-out evaluation is organization-wide only.')
    with tab[3]:
        for dim in ('product_category','sales_channel','payment_method'):segment_view(sales,dim)
    with tab[4]:
        severity=st.multiselect('Severity',['CRITICAL','WARNING'],default=['CRITICAL','WARNING']); metric_filter=st.selectbox('Alert KPI',['All KPIs',*LABELS],format_func=lambda x:LABELS.get(x,x)); a=alerts.loc[alerts.severity.isin(severity)]
        if metric_filter!='All KPIs':a=a.loc[a.metric_name.eq(metric_filter)]
        shown=display_alerts(a); st.write(f'{len(a):,} matching alerts');st.dataframe(shown,hide_index=True,use_container_width=True)
        st.download_button('Download filtered alerts (CSV)',shown.to_csv(index=False).encode('utf-8'),'filtered_alerts.csv','text/csv',key='alert_dl',on_click='ignore')
        if not a.empty:
            ident=st.selectbox('Investigate alert',a.alert_id.tolist(),format_func=lambda x:x[:16]); detail=a.loc[a.alert_id.eq(ident)].iloc[0]; ts=detail.window_start; affected=sales.loc[sales.event_time.ge(ts)&sales.event_time.lt(detail.window_end)]
            st.write(detail.recommended_action);st.caption(f'Business interval {ts} to {detail.window_end}; supporting aggregated transactions: {len(affected)}')
            support=segment(affected,'product_category'); support['successful_value_inr']=support['successful_value_paise']/100
            st.dataframe(support[['product_category','valid_orders','failed_orders','successful_value_inr','failure_pct']],hide_index=True)
    with tab[5]:
        st.subheader('Full-run data quality'); cols=st.columns(4)
        for c,label,key in zip(cols,['Bronze','Silver','Duplicates','Invalid'],['bronze_rows','silver_rows','duplicate_rows','invalid_rows']):c.metric(label,f'{phase[key]:,}')
        st.write('Gold analytical rows:',phase['gold_rows'],'· closure QA:',phase['checks_passed'],'passed · zero unexplained losses under the tested run.')
        st.write('Checkpoint recovery: verified controlled stop/restart. Gold watermark drops:',sum(x['watermark_dropped_state_rows'] for x in pipeline['gold_stages']))
        p=phase['performance']; st.dataframe(pd.DataFrame(p['publisher_sessions']),hide_index=True); st.write('Kafka acknowledgement latency (ms)',p['ack_latency_ms'])
        st.dataframe(pd.DataFrame([{'Stage':'Bronze '+str(x['stage']),'Seconds':x['elapsed_seconds']} for x in p['bronze_sessions']]+[{'Stage':'Silver validation','Seconds':p['silver_validation_seconds']},{'Stage':'Silver deduplication','Seconds':p['silver_dedup_seconds']},{'Stage':'Gold aggregation','Seconds':sum(p['gold_stage_seconds'])},{'Stage':'Anomaly scoring','Seconds':p['actual_gold_scoring_seconds']}]),hide_index=True)
        st.dataframe(pd.DataFrame([{'Stage':x['stage'],'Processed rows':x['input_rows'],'Catch-up events/s':x['input_rows']/x['elapsed_seconds'],'Median producer-to-Bronze (s)':x['producer_to_bronze_seconds']['median']} for x in p['bronze_sessions']]),hide_index=True)
        st.caption('Bronze ingestion delay includes deliberate backlog. Live alert delivery and dashboard refresh latency are not yet measured.')
        st.dataframe(pd.DataFrame(b['manifest'])[['layer','rows','rowset_sha256']],hide_index=True)
    with tab[6]:
        m=phase['heldout_metrics']; st.subheader('Frozen held-out evaluation — ALL scope, October 4–5 UTC'); cols=st.columns(4)
        for c,label,key in zip(cols,['Precision','Recall','F1','Incident detection'],['precision','recall_all','f1_all','incident_detection_rate']):c.metric(label,pct(m[key]))
        st.dataframe(pd.DataFrame([{'Actual':'Anomalous','Alert':m['tp'],'No alert':m['fn_eligible']},{'Actual':'Non-anomalous','Alert':m['fp'],'No alert':m['tn']}]),hide_index=True)
        st.write(f"Eligible: {m['eligible']:,}; suppressed: {m['suppressed']:,}; suppressed labelled misses: {m['fn_suppressed']}; false-positive rate: {pct(m['fpr_eligible'])}.")
        st.dataframe(pd.DataFrame(m['incidents']),hide_index=True); st.write('Static payment rule comparison');st.dataframe(pd.DataFrame([{'Method':'Static 20%',**b['evaluation']['payment_baseline']['static_20_percent']},{'Method':'Rolling',**b['evaluation']['payment_baseline']['rolling']}]),hide_index=True)
        st.warning('The order-volume incident was missed. Alerts are investigation signals, not confirmed causes. Labels are synthetic and regional observations are not formally labelled.')
        st.caption('Single-broker prototype; Databricks is a bounded cloud snapshot. Not a production financial reporting or autonomous decision system.')

dashboard()
