"""Plotly figures shared by the app and standalone tests."""
import plotly.graph_objects as go
from dashboard_data import LABELS
GREEN='#285943'; GOLD='#B88637'; RED='#B83D43'; CREAM='#FFFDF7'; GRAY='#766E60'

def theme(fig):
    fig.update_layout(template='plotly_white',paper_bgcolor=CREAM,plot_bgcolor=CREAM,font=dict(color='#28382F'),margin=dict(l=15,r=15,t=38,b=15),legend=dict(orientation='h',y=1.08),hovermode='x unified')
    return fig

def trend(scores,metric,z):
    df=scores.loc[scores.metric_name.eq(metric)].sort_values('window_start').copy()
    for c in ('current_value','baseline_value','baseline_std'):
        df[c]=df[c].astype(float)
        if metric=='successful_value_paise':df[c]/=100
    complete=df.coverage.isin(['OBSERVED','CONFIRMED_ZERO']); eligible=df.status.isin(['ALERT','NORMAL']); current=df.current_value.where(complete); base=df.baseline_value.where(eligible)
    fig=go.Figure()
    if metric!='payment_failure_rate_pct':
        upper=(base+z*df.baseline_std).where(eligible); lower=(base-z*df.baseline_std).clip(lower=0).where(eligible)
        fig.add_trace(go.Scatter(x=df.window_start,y=upper,name='Statistical upper band',line=dict(width=1,color=GOLD,dash='dot'),connectgaps=False))
        fig.add_trace(go.Scatter(x=df.window_start,y=lower,name='Statistical lower band',line=dict(width=1,color=GOLD,dash='dot'),connectgaps=False))
    fig.add_trace(go.Scatter(x=df.window_start,y=base,name='Rolling baseline',line=dict(color=GOLD),connectgaps=False))
    fig.add_trace(go.Scatter(x=df.window_start,y=current,name='Observed KPI',line=dict(color=GREEN),connectgaps=False))
    a=df.loc[df.status.eq('ALERT')]; fig.add_trace(go.Scatter(x=a.window_start,y=a.current_value,mode='markers',name='Alerts',marker=dict(color=RED,size=7)))
    fig.update_yaxes(title_text=LABELS[metric]+(' (₹)' if metric=='successful_value_paise' else ' (%)' if metric=='payment_failure_rate_pct' else ''))
    fig.update_xaxes(title_text='Business event time (UTC)')
    return theme(fig)

def bars(df,dimension,metric,title,scale=1):
    fig=go.Figure(go.Bar(x=df[dimension],y=df[metric]/scale,marker_color=GREEN,hovertemplate='%{x}: %{y:,.2f}<extra></extra>'))
    fig.update_layout(title=title); return theme(fig)
