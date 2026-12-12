"""Execute and save the final notebook using the existing Jupyter kernel client."""
import hashlib
import json
import os
from pathlib import Path
from queue import Empty
import sys
import tempfile
import time

import nbformat
from jupyter_client import KernelManager
from nbformat.v4 import output_from_msg
from final_notebook_qa import ROOT, NOTEBOOK, SOURCE_HASH, inspect_notebook, need


def receive(get_message, deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError('Notebook cell timed out')
    try:
        return get_message(timeout=remaining)
    except Empty as exc:
        raise TimeoutError('Notebook cell timed out') from exc


def execute_cell(client, cell, expected):
    msg_id = client.execute(cell.source, store_history=True, allow_stdin=False, stop_on_error=True)
    deadline = time.monotonic() + 600
    outputs = []
    while True:
        msg = receive(client.get_iopub_msg, deadline)
        if msg.get('parent_header', {}).get('msg_id') != msg_id:
            continue
        kind = msg['msg_type']
        if kind == 'status' and msg['content']['execution_state'] == 'idle':
            break
        if kind in ('stream', 'display_data', 'execute_result', 'error'):
            outputs.append(output_from_msg(msg))
        elif kind in ('clear_output', 'update_display_data'):
            raise RuntimeError(f'Unexpected output update: {kind}')
    while True:
        reply = receive(client.get_shell_msg, deadline)
        if reply.get('parent_header', {}).get('msg_id') == msg_id:
            break
    result = reply['content']
    if result['status'] != 'ok':
        raise RuntimeError('\n'.join(result.get('traceback', [])) or str(result))
    need(result['execution_count'] == expected, f'Unexpected kernel count: {result["execution_count"]}')
    need(not any(o.output_type == 'error' for o in outputs), 'Cell returned error output')
    cell.execution_count = result['execution_count']
    cell.outputs = outputs
    print(f'Cell {expected:02d}/17 | PASS | {len(outputs)} outputs', flush=True)


def main():
    if sys.platform == 'win32':
        need(Path(sys.executable).resolve() == (ROOT / '.venv/Scripts/python.exe').resolve(), 'Use the frozen project virtual environment')
    original = NOTEBOOK.read_bytes()
    notebook = nbformat.reads(original.decode('utf-8-sig'), as_version=4)
    nbformat.validate(notebook)
    digest = hashlib.sha256(json.dumps([(c.cell_type,c.source) for c in notebook.cells],ensure_ascii=False,separators=(',',':')).encode()).hexdigest()
    need(digest == SOURCE_HASH, 'Notebook source fingerprint differs from verified source')
    cells = [c for c in notebook.cells if c.cell_type == 'code']
    need(len(cells) == 17, 'Expected 17 code cells')
    for cell in cells:
        cell.execution_count = None
        cell.outputs = []
    km = KernelManager(kernel_name='python3')
    # Use this exact interpreter, not a possibly stale registered interpreter.
    km.kernel_spec.argv = [sys.executable, '-m', 'ipykernel_launcher', '-f', '{connection_file}']
    env = os.environ.copy()
    env['MPLBACKEND'] = 'module://matplotlib_inline.backend_inline'
    client = None
    try:
        km.start_kernel(cwd=str(ROOT), env=env)
        client = km.client()
        client.start_channels()
        client.wait_for_ready(timeout=120)
        for i, cell in enumerate(cells, 1):
            execute_cell(client, cell, i)
    finally:
        try:
            if client is not None:
                client.stop_channels()
        finally:
            if km.has_kernel:
                km.shutdown_kernel(now=True)
    stats = inspect_notebook(notebook)
    need(NOTEBOOK.read_bytes() == original, 'Notebook changed during execution; refusing to overwrite')
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=NOTEBOOK.parent, suffix='.tmp.ipynb', delete=False) as handle:
            tmp = Path(handle.name)
            nbformat.write(notebook, handle)
        inspect_notebook(nbformat.read(tmp, as_version=4))
        tmp.replace(NOTEBOOK)
    finally:
        if tmp is not None and tmp.exists():
            tmp.unlink()
    print('Saved execution counts:', [c.execution_count for c in cells])
    print(json.dumps(stats, indent=2))
    print('CLEAN NOTEBOOK EXECUTION: PASS')


if __name__ == '__main__':
    main()
