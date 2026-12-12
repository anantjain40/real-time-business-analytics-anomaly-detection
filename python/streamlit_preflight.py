import json

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import plotly.express as px
import streamlit as st


ROOT = Path(__file__).resolve().parents[1]

MANIFEST = (
    ROOT
    / "output"
    / "reports"
    / "streaming_preflight_current.json"
)

st.set_page_config(
    page_title="Project 15 Environment Preflight",
    layout="wide"
)

st.title("Project 15 — Streaming Environment QA")

st.caption(
    "Verified technical snapshot | "
    "Not a live business replay"
)

st.session_state.setdefault("refresh_count", 0)


@st.fragment(run_every="5s")
def analytical_dashboard():

    manifest = json.loads(
        MANIFEST.read_text(encoding="utf-8")
    )

    run_dir = (
        ROOT
        / "output"
        / "preflight_streaming"
        / manifest["run_id"]
    )

    qa = json.loads(
        (run_dir / "independent_qa.json")
        .read_text(encoding="utf-8")
    )

    assert qa["overall_status"] == "PASS"

    df = (
        pq.read_table(run_dir / "parquet")
        .to_pandas()
        .sort_values("region")
        .reset_index(drop=True)
    )

    events = int(df["event_count"].sum())

    revenue = int(df["total_revenue"].sum())

    aov = revenue / events

    assert len(df) == 2
    assert events == 4
    assert revenue == 1000
    assert aov == 250

    assert df["region"].tolist() == [
        "North", "South"
    ]

    assert df["total_revenue"].tolist() == [
        400, 600
    ]

    st.success(
        "Parquet reading and KPI reconciliation: PASS"
    )

    col1, col2, col3, col4 = st.columns(4)

    col1.metric("Sales events", events)

    col2.metric("Revenue", f"₹{revenue:,}")

    col3.metric("Average order value", f"₹{aov:,.2f}")

    col4.metric("Regional aggregates", len(df))

    fig = px.bar(
        df,
        x="region",
        y="total_revenue",
        color="region",
        text="total_revenue",
        title="Verified Revenue by Region",
        color_discrete_map={
            "North": "#45865A",
            "South": "#B88637"
        }
    )

    fig.update_layout(
        showlegend=False,
        xaxis_title="Region",
        yaxis_title="Revenue (INR)"
    )

    st.plotly_chart(fig)

    st.subheader("Actual Spark analytical output")

    st.dataframe(df, hide_index=True)

    st.session_state.refresh_count += 1

    st.caption(
        f"Refresh counter: "
        f"{st.session_state.refresh_count}"
    )

    st.caption(
        "Last refreshed (UTC): "
        + datetime.now(timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
    )

    st.caption(
        f"Streamlit version: {st.__version__}"
    )


analytical_dashboard()