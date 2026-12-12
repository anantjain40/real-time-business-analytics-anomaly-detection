"""Live page for the existing Command Center (server-side observation telemetry)."""
import sys,uuid
from pathlib import Path
from datetime import datetime
import streamlit as st
import pandas as pd
import plotly.express as px
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'python'))
from live_contract import LIVE,current,read,atomic,now
st.set_page_config(page_title='Live Kafka Replay',layout='wide')
st.title('Live Business Replay')
st.caption('KAFKA · SPARK STRUCTURED STREAMING · FROZEN ANOMALY POLICY')
st.info('Bounded synthetic historical replay. KPIs include all validated arrivals; Gold and alerts use only finalized windows. This page never publishes transactions.')
if 'live_session_id' not in st.session_state:st.session_state.live_session_id=uuid.uuid4().hex

def money(p):return f'₹{p/100:,.2f}'
@st.fragment(run_every='5s')
def live():
    if not (LIVE/'current.json').exists():st.warning('Initialize the live run in Windows PowerShell.');return
    try:folder,cfg=current()
    except (OSError,ValueError,AssertionError,KeyError) as e:st.warning(f'Run configuration not readable: {e}');return
    st.caption(f"Run: {cfg['run_id']} · Checked UTC: {now()}")
    if not (folder/'snapshot.json').exists():st.warning('Awaiting the first Spark micro-batch.');return
    try:s=read(folder/'snapshot.json')
    except (OSError,ValueError) as e:st.warning(f'Snapshot temporarily unavailable: {e}');return
    assert s['run_id']==cfg['run_id'] and s['planned']==cfg['planned']
    complete=(folder/'complete.json').exists();age=(datetime.fromisoformat(now())-datetime.fromisoformat(s['published_at_utc'])).total_seconds()
    if complete:st.success('REPLAY COMPLETE — saved final live-run result')
    elif age>30:st.warning('No new snapshot for over 30 seconds — current query health not established')
    else:st.success('Recent incoming data — active replay demonstration; query health not independently polled')
    st.caption(f"Snapshot generation {s['generation']} · Published UTC {s['published_at_utc']} · Age {age:.2f} s · Last event {s['last_event_utc']} · Finalization cutoff {s['watermark_utc']}")
    st.progress(s['received']/s['planned'],text=f"Received {s['received']} / {s['planned']} validated transactions")
    k=s['metrics'];c=st.columns(3);c[0].metric('Valid orders',k['valid_orders']);c[1].metric('Successful transaction value',money(k['successful_value_paise']));c[2].metric('Payment failure rate',f"{100*k['failed_orders']/k['valid_orders']:.2f}%")
    c=st.columns(3);c[0].metric('Successful orders',k['successful_orders']);c[1].metric('Finalized Gold rows',len(s['gold']));c[2].metric('All-scope alerts',len(s['alerts']))
    g=pd.DataFrame([r for r in s['gold'] if r['scope']=='ALL']);st.subheader('Finalized five-minute successful transaction value')
    if not g.empty:
        g['Successful value (INR)']=g.successful_value_paise/100;g['window_start']=pd.to_datetime(g.window_start,utc=True)
        fig=px.line(g,x='window_start',y='Successful value (INR)',markers=True);fig.update_traces(line_color='#285943');st.plotly_chart(fig,key='live_gold',use_container_width=True)
    else:st.caption('Warm-up: no finalized observed windows yet.')
    st.subheader('Newly detected anomaly alerts')
    if s['alerts']:
        a=pd.DataFrame(s['alerts']);st.dataframe(a[['window_start','business_scope','metric_name','severity','current_value','baseline_value','anomaly_score','alert_timestamp','metric_unit']].sort_values('alert_timestamp',ascending=False),hide_index=True,use_container_width=True)
        st.caption('Monetary detector values in the table are integer paise, as indicated by metric_unit.')
    else:st.caption('No finalized alert yet; baseline warm-up may still be in progress.')
    # This records server-side fragment observation, not browser paint time.
    path=folder/'observations'/st.session_state.live_session_id/f"{s['generation']:012d}.json"
    if not path.exists():
        atomic(path,dict(run_id=s['run_id'],session_id=st.session_state.live_session_id,generation=s['generation'],received=s['received'],snapshot_published_at_utc=s['published_at_utc'],observed_at_utc=now(),alert_ids=[a['alert_id'] for a in s['alerts']]))
    st.caption('Refresh telemetry: server-side fragment observation is recorded once per generation for this browser session.')
live()
