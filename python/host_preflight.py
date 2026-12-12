import json
import re
import subprocess
import sys
import time
from pathlib import Path
from importlib.metadata import version


ROOT = Path(__file__).resolve().parents[1]

REPORT_DIR = ROOT / "output" / "reports"
REPORT_DIR.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------
# 1. Verify installed versions against resolution plan
# --------------------------------------------------

plan = json.loads(
    (REPORT_DIR / "host_dependency_plan.json").read_text(
        encoding="utf-8"
    )
)

version_results = []

for package in plan["install"]:

    name = package["metadata"]["name"]
    expected = package["metadata"]["version"]

    try:
        actual = version(name)
    except Exception:
        actual = "NOT INSTALLED"

    version_results.append({
        "package": name,
        "expected": expected,
        "actual": actual,
        "passed": actual == expected
    })


# --------------------------------------------------
# 2. Independent functional test cases
# --------------------------------------------------

tests = {

    "NumPy numerical operations": """
import numpy as np

values = np.array([100, 200, 300])

assert values.sum() == 600
assert values.mean() == 200

print("NumPy:", np.__version__)
""",

    "Pandas analytical operations": """
import pandas as pd

df = pd.DataFrame({
    "region": ["North", "South", "North"],
    "revenue": [100, 200, 300]
})

result = df.groupby("region")["revenue"].sum()

assert result["North"] == 400
assert result["South"] == 200
assert df["revenue"].sum() == 600

print("Pandas:", pd.__version__)
""",

    "PyArrow Parquet round trip": """
import tempfile
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

with tempfile.TemporaryDirectory() as folder:

    path = Path(folder) / "test.parquet"

    df = pd.DataFrame({
        "order_id": [1, 2, 3],
        "revenue": [100, 200, 300]
    })

    table = pa.Table.from_pandas(df)

    pq.write_table(table, path)

    result = pq.read_table(path).to_pandas()

    assert len(result) == 3
    assert result["revenue"].sum() == 600
    assert result.equals(df)

print("PyArrow:", pa.__version__)
""",

    "Matplotlib figure generation": """
import tempfile
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

with tempfile.TemporaryDirectory() as folder:

    path = Path(folder) / "test.png"

    fig, ax = plt.subplots()

    ax.bar(["North", "South"], [400, 200])

    fig.savefig(path)

    plt.close(fig)

    assert path.exists()
    assert path.stat().st_size > 0

print("Matplotlib:", matplotlib.__version__)
""",

    "Plotly interactive chart generation": """
import json
import plotly
import plotly.graph_objects as go

fig = go.Figure(
    go.Bar(
        x=["North", "South"],
        y=[400, 200]
    )
)

result = json.loads(fig.to_json())

assert result["data"][0]["type"] == "bar"
assert result["data"][0]["y"] == [400, 200]

print("Plotly:", plotly.__version__)
""",

    "Kafka Python client import": """
import kafka

from kafka import KafkaProducer, KafkaConsumer

assert callable(KafkaProducer)
assert callable(KafkaConsumer)

print("Kafka Python client:", kafka.__version__)
""",

    "Environment configuration parsing": """
from io import StringIO
from dotenv import dotenv_values

config = dotenv_values(
    stream=StringIO(
        "KAFKA_TOPIC=project15-preflight\\n"
        "EVENTS_PER_SECOND=10\\n"
    )
)

assert config["KAFKA_TOPIC"] == "project15-preflight"
assert config["EVENTS_PER_SECOND"] == "10"
""",

    "Pytest execution": """
import tempfile
from pathlib import Path
import pytest

with tempfile.TemporaryDirectory() as folder:

    path = Path(folder) / "test_math.py"

    path.write_text(
        "def test_total():\\n"
        "    assert sum([100, 200, 300]) == 600\\n",
        encoding="utf-8"
    )

    result = pytest.main([
        str(path),
        "-q",
        "-p", "no:cacheprovider"
    ])

    assert result == 0
""",

    "Jupyter and ZeroMQ functionality": """
import ipykernel
import zmq

from jupyter_client import KernelManager

context = zmq.Context()

sock = context.socket(zmq.PAIR)
sock.close()

context.term()

print("ipykernel:", ipykernel.__version__)
print("ZeroMQ:", zmq.__version__)
""",

    "Notebook format validation": """
import nbformat

notebook = nbformat.v4.new_notebook()

notebook.cells = [
    nbformat.v4.new_markdown_cell("# Preflight"),
    nbformat.v4.new_code_cell("print(600)")
]

nbformat.validate(notebook)

assert len(notebook.cells) == 2

print("nbformat:", nbformat.__version__)
""",

    "Streamlit application execution": """
from streamlit.testing.v1 import AppTest

app = AppTest.from_string(
    '''
import streamlit as st
import pandas as pd

st.title("Project 15 Preflight")

df = pd.DataFrame({
    "revenue": [100, 200, 300]
})

st.metric("Revenue", int(df["revenue"].sum()))
st.dataframe(df)
'''
)

app.run(timeout=30)

assert len(app.exception) == 0
assert app.metric[0].value == "600"

print("Streamlit application test successful")
"""
}


# --------------------------------------------------
# 3. Execute each test independently
# --------------------------------------------------

print("\n===== PROJECT 15 HOST FUNCTIONAL QA =====")

print(f"\nPython: {sys.version.split()[0]}")
print(f"Executable: {sys.executable}")

assert sys.prefix != sys.base_prefix

matched = sum(
    item["passed"]
    for item in version_results
)

print(
    f"\nExact dependency versions: "
    f"{matched}/{len(version_results)}"
)

results = []

for number, (name, code) in enumerate(
    tests.items(),
    start=1
):

    start = time.perf_counter()

    try:

        process = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            errors="replace",
            timeout=90,
            cwd=ROOT
        )

        passed = process.returncode == 0

        details = (
            process.stdout + "\n" + process.stderr
        ).strip()

        return_code = process.returncode

    except subprocess.TimeoutExpired:

        passed = False
        details = "Test exceeded 90-second timeout."
        return_code = None

    except Exception as exc:

        passed = False
        details = repr(exc)
        return_code = None

    elapsed = round(
        time.perf_counter() - start, 3
    )

    status = "PASS" if passed else "FAIL"

    print(
        f"{number:02d}. {name:<45} | "
        f"{status} | {elapsed:.2f}s",
        flush=True
    )

    if not passed:
        print(details, flush=True)

    results.append({
        "test": name,
        "passed": passed,
        "return_code": return_code,
        "duration_seconds": elapsed,
        "details": details
    })


# --------------------------------------------------
# 4. Save the consolidated QA report
# --------------------------------------------------

passed_count = sum(
    item["passed"] for item in results
)

overall_pass = (
    passed_count == len(tests)
    and matched == len(version_results) == 72
)

report = {
    "python_version": sys.version.split()[0],
    "python_executable": sys.executable,
    "dependency_count": len(version_results),
    "dependency_versions_matched": matched,
    "dependency_version_results": version_results,
    "functional_tests": len(results),
    "functional_tests_passed": passed_count,
    "functional_tests_failed": (
        len(results) - passed_count
    ),
    "results": results,
    "overall_status": (
        "PASS" if overall_pass else "FAIL"
    )
}

report_path = REPORT_DIR / "host_functional_qa.json"

report_path.write_text(
    json.dumps(report, indent=2),
    encoding="utf-8"
)


# --------------------------------------------------
# 5. Final summary
# --------------------------------------------------

print("\n===== HOST FUNCTIONAL QA SUMMARY =====")

print(
    f"Dependency version matches: "
    f"{matched}/{len(version_results)}"
)

print(
    f"Functional tests passed: "
    f"{passed_count}/{len(results)}"
)

print(
    f"Functional tests failed: "
    f"{len(results) - passed_count}"
)

print(f"QA report: {report_path}")

print(f"QA STATUS: {report['overall_status']}")

if not overall_pass:
    sys.exit(1)