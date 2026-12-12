"""Verify clean execution of the final analytical notebook without starting services."""
import ast
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
import nbformat
from executive_report import read, sha, verify_hashes, need

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / 'notebooks/streaming_business_analytics.ipynb'
SOURCE_HASH = 'eb483837e30340c4fd0d4b63aea31460e7157eb65399b1bdedfbec21e7e52604'
MARKER = '===== FINAL ANALYTICAL NOTEBOOK: PASS ====='


def inspect_notebook(nb):
    nbformat.validate(nb)
    digest = hashlib.sha256(json.dumps([(c.cell_type,c.source) for c in nb.cells],ensure_ascii=False,separators=(',',':')).encode()).hexdigest()
    need(digest == SOURCE_HASH, 'Notebook sources differ from the verified clean notebook.')
    code = [c for c in nb.cells if c.cell_type == 'code']
    headings = [c for c in nb.cells if c.cell_type == 'markdown' and c.source.startswith('## ')]
    need(len(code)==17 and len(headings)==36 and len(nb.cells)==54,'Notebook structure mismatch')
    for c in code:
        ast.parse(c.source,feature_version=(3,10))
    need([c.execution_count for c in code]==list(range(1,len(code)+1)), 'Restart the kernel, Run All, then save the notebook; execution counts must be consecutive.')
    outputs = [o for c in code for o in c.get('outputs',[])]
    errors = [o for o in outputs if o.output_type=='error']
    need(not errors, 'Notebook contains unresolved error outputs')
    figures = sum(any(m in o.get('data',{}) for m in ('image/png','image/svg+xml','image/jpeg')) for o in outputs)
    need(figures==6, f'Expected six rendered charts; found {figures}')
    final_text='\n'.join(o.get('text','') for o in code[-1].get('outputs',[]) if o.output_type=='stream')
    need(MARKER in final_text, 'Final analytical PASS marker missing')
    return dict(sections=len(headings),code_cells=len(code),total_cells=len(nb.cells),outputs=len(outputs),figures=figures,error_outputs=len(errors),source_sha256=digest)


def main():
    if sys.platform=='win32':
        need(Path(sys.executable).resolve()==(ROOT/'.venv/Scripts/python.exe').resolve(),'Use the frozen project virtual environment')
    stats=inspect_notebook(nbformat.read(NOTEBOOK,as_version=4))
    print('Notebook structure, source fingerprint and syntax | PASS')
    print('Consecutive clean execution and six rendered charts | PASS')
    qpath=ROOT/'output/reports/executive_report_qa.json';q=read(qpath)
    p4path=ROOT/'output/phase4_completion_report.json';p4=read(p4path)
    report=ROOT/'output/reports/executive_decision_report.md'
    need(q['overall_status']==p4['overall_status']=='PASS','Unverified upstream reports')
    need(sha(report)==q['report_sha256'],'Executive report changed')
    verify_hashes(ROOT,q['input_sha256']);verify_hashes(ROOT,p4['artifact_sha256'])
    print('Frozen upstream evidence and executive report | PASS')
    record=dict(overall_status='PASS',verified_at_utc=datetime.now(timezone.utc).isoformat(),**stats,notebook_sha256=sha(NOTEBOOK),executive_qa_sha256=sha(qpath),phase4_sha256=sha(p4path),executive_report_sha256=sha(report),verification_note='Saved notebook outputs and consecutive execution counts verified; separate runtime evidence retained. No new Kafka, Spark or cloud execution.')
    dest=ROOT/'output/reports/final_notebook_qa.json';tmp=dest.with_suffix('.json.tmp');tmp.write_text(json.dumps(record,indent=2),encoding='utf-8');tmp.replace(dest)
    print(json.dumps(stats,indent=2));print('Notebook SHA-256:',record['notebook_sha256']);print('===== FINAL NOTEBOOK EXPORT QA: PASS =====')

if __name__=='__main__': main()
