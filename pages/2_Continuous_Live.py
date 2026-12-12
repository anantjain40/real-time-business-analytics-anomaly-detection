"""Continuous synthetic replay UI; start/stop request files, no subprocess launch."""
import sys,uuid
from pathlib import Path
from datetime import datetime
import streamlit as st
import pandas as pd
import plotly.express as px
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'python'))
from continuous_contract import BASE,current,read,atomic,now,epoch,KEEP
from launcher_support import CONTROL,launcher_status,write_json
st.set_page_config(page_title='Continuous Live',layout='wide')
st.title('Continuous Business Intelligence')
st.caption('KAFKA · SPARK STRUCTURED STREAMING · FROZEN ANOMALY POLICY')
st.info('Synthetic interview demonstration. Simulated event time advances 15 seconds per transaction (about 75× wall clock at 5 events/s). No real customer activity. Historical results remain separate.')
if 'continuous_session' not in st.session_state:st.session_state.continuous_session=uuid.uuid4().hex

def money(p):return f'₹{p/100:,.2f}'
@st.fragment(run_every='5s')
def page():
    supervisor=launcher_status()
    if supervisor:st.caption('Launcher: '+supervisor['message'])
    if not (BASE/'current.json').exists():st.warning('Open Start_Dashboard.bat to prepare a run.');return
    try:folder,cfg=current()
    except (OSError,ValueError,AssertionError,KeyError) as e:st.warning(f'Run not readable: {e}');return
    complete=(folder/'complete.json').exists();failed=(folder/'failed.json').exists();armed=(folder/'armed.json').exists();started=(folder/'start.json').exists();stopping=(folder/'stop.json').exists()
    st.caption(f"Run {cfg['run_id']} · Checked UTC {now()}")
    pause=folder/'pause.json';paused=folder/'paused.json'
    finished=(folder/'publisher.json').exists()
    pending_pause=pause.exists();confirmed_pause=paused.exists()
    managed=supervisor is not None and supervisor['run_id']==cfg['run_id']
    preparing=supervisor is not None and supervisor['state'] in ('BOOTING','PREPARING')
    live=armed and started and not (stopping or complete or failed or finished or preparing)
    c=st.columns(4)
    if c[0].button('Start continuous feed',disabled=not armed or started or stopping or complete or failed or finished or preparing,key='continuous_start'):
        atomic(folder/'start.json',{'requested_at_utc':now()});st.rerun()
    if c[1].button('Pause feed',disabled=not live or pending_pause or confirmed_pause,key='continuous_pause'):
        atomic(pause,{'requested_at_utc':now()});st.rerun()
    if c[2].button('Resume feed',disabled=not live or not pending_pause or not confirmed_pause,key='continuous_resume'):
        pause.unlink(missing_ok=True);st.rerun()
    if c[3].button('Stop & drain pipeline',disabled=not armed or stopping or complete or failed or finished or preparing,key='continuous_stop'):
        atomic(folder/'stop.json',{'requested_at_utc':now()});st.rerun()
    if managed and complete and supervisor['state']=='IDLE':
        restart_col,exit_col=st.columns(2)
        if restart_col.button('Restart new demonstration',key='continuous_restart'):
            write_json(CONTROL/'restart.json',dict(action='restart',launcher_id=supervisor['launcher_id'],run_id=cfg['run_id']))
            st.info('Restart requested — preparing a fresh run automatically.')
        if exit_col.button('Close launcher',key='continuous_exit'):
            write_json(CONTROL/'restart.json',dict(action='exit',launcher_id=supervisor['launcher_id'],run_id=cfg['run_id']))
            st.info('Closing the dashboard server. Kafka will remain available.')
    elif complete and not supervisor:
        st.info('To restart automatically, open Start_Dashboard.bat (close the manually started Streamlit server first).')
    if failed:st.error(f"Run failed: {read(folder/'failed.json').get('error','Unknown')}")
    elif complete:st.success('STOPPED — all acknowledged messages drained; final result retained')
    elif stopping:st.warning('Stop requested — draining Kafka backlog')
    elif (folder/'publisher.json').exists():st.warning('Publisher finished — draining Kafka backlog')
    elif pending_pause and confirmed_pause:st.info('PAUSED — producer is idle; Spark may finish already acknowledged messages.')
    elif pending_pause:st.warning('Pause requested — waiting for producer acknowledgement.')
    elif confirmed_pause:st.info('Resume requested — waiting for producer.')
    elif not armed:st.warning('Awaiting Spark and armed Windows producer')
    elif not started:st.info('Ready — click Start continuous feed')
    if not (folder/'snapshot.json').exists():return
    try:s=read(folder/'snapshot.json')
    except (OSError,ValueError) as e:st.warning(f'Snapshot temporarily unreadable: {e}');return
    assert s['run_id']==cfg['run_id']
    if s['published_at_utc']:
        age=(datetime.fromisoformat(now())-datetime.fromisoformat(s['published_at_utc'])).total_seconds()
        if started and not (complete or stopping or failed or finished or pending_pause or confirmed_pause):
            if age<=30:st.success('Recent incoming data — active synthetic feed')
            else:st.warning('No new snapshot for 30 seconds; check terminals')
        st.caption(f"Generation {s['generation']} · Snapshot age {age:.2f}s · Simulated last event {s['last_event_utc']} · Finalization cutoff {s['watermark_utc']}")
    elif started and not (complete or failed or pending_pause or confirmed_pause):st.info('Awaiting first committed micro-batch')
    k=s['metrics'];n=k['valid_orders'];c=st.columns(3)
    c[0].metric('Cumulative valid orders',f'{n:,}');c[1].metric('Successful transaction value',money(k['successful_value_paise']));c[2].metric('Payment failure rate',f"{100*k['failed_orders']/n:.2f}%" if n else '—')
    c=st.columns(3);c[0].metric('Successful orders',f"{k['successful_orders']:,}");c[1].metric('Finalized Gold rows',f"{s['finalized_gold_count']:,}");c[2].metric('Cumulative alerts',f"{s['alert_count']:,}")
    st.caption(f'Retains {KEEP} completed five-minute windows plus open windows, and last 100 snapshot generations. Cumulative counts do not reset as windows expire.')
    if s['history']:
        h=pd.DataFrame(s['history']);fig=px.line(h,x='generation',y='received',markers=True,title='Live cumulative arrivals');fig.update_traces(line_color='#285943');st.plotly_chart(fig,key='continuous_arrivals',use_container_width=True)
    g=pd.DataFrame([r for r in s['groups'] if r['scope']=='ALL' and epoch(r['window_start'])<=s['last_finalized']]);st.subheader('Recent finalized five-minute successful value')
    if not g.empty:
        g['Successful value (INR)']=g.successful_value_paise/100;g['window_start']=pd.to_datetime(g.window_start,utc=True);fig=px.line(g,x='window_start',y='Successful value (INR)',markers=True);fig.update_traces(line_color='#285943');st.plotly_chart(fig,key='continuous_gold',use_container_width=True)
    else:st.caption('Awaiting finalized windows.')
    st.subheader('Recent anomaly alerts')
    if s['recent_alerts']:
        a=pd.DataFrame(s['recent_alerts']);st.dataframe(a[['window_start','business_scope','metric_name','severity','current_value','baseline_value','anomaly_score','alert_timestamp','metric_unit']].sort_values('alert_timestamp',ascending=False),hide_index=True,use_container_width=True)
    else:st.caption('No alerts yet; rolling history warms up first.')
    if s['generation']:
        p=folder/'observations'/f"{st.session_state.continuous_session}.json"
        observations=read(p) if p.exists() else []
        if not observations or observations[-1]['generation']!=s['generation']:
            observations.append(dict(generation=s['generation'],received=n,alert_count=s['alert_count'],published_at_utc=s['published_at_utc'],observed_at_utc=now()))
            atomic(p,observations[-100:])
    st.caption('Pause keeps the producer and Spark running; Stop drains acknowledged messages. Restart requests a new run from the Windows launcher. Existing runs are retained.')
page()
