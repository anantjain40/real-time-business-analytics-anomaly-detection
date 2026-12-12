"""Read-only evidence verification and documentation release receipt."""
import hashlib
import json
import re
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parent.parent


def need(ok, message):
    if not ok:
        raise ValueError(message)


def sha(path):
    h = hashlib.sha256()
    with path.open('rb') as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def read(path):
    return json.loads(path.read_text(encoding='utf-8-sig'))


def verify_manifest(root, manifest):
    need(isinstance(manifest, dict) and bool(manifest), 'Empty fingerprint manifest')
    for name, expected in manifest.items():
        p = (root / name).resolve()
        need(p.is_relative_to(root.resolve()) and p.is_file(), f'Missing or unsafe path: {name}')
        need(sha(p) == expected, f'Fingerprint mismatch: {name}')
    return len(manifest)


def verify_links(root, docs):
    count = 0
    for name in docs:
        if not name.endswith('.md'):
            continue
        p = root / name
        for target in re.findall(r'\]\(([^)]+)\)', p.read_text(encoding='utf-8')):
            if target.startswith(('http://', 'https://', '#')):
                continue
            dest = (p.parent / target.split('#', 1)[0]).resolve()
            need(dest.is_relative_to(root.resolve()) and dest.exists(), f'Broken local link: {name}: {target}')
            count += 1
    return count


def validate_final(report):
    need(report['overall_status'] == 'PASS' and report['checks_passed'] == 36 and report['checks_failed'] == 0 and report['regression_tests'] == 39, 'Final integrated QA not accepted')
    need(report['business_metrics'] == {'valid_orders':14934,'successful_orders':14097,'failed_orders':837,'ordered_quantity':24073,'total_order_value_paise':8080381015,'successful_value_paise':7635854774,'failed_value_paise':444526241}, 'Business KPI mismatch')
    need({k:v['rows'] for k,v in report['cloud_rowsets'].items()} == {'bronze':14937,'silver':14934,'gold':6980}, 'Cloud count mismatch')
    need(report['notebook_sha256'] == 'b7d5cf4130e6725f52cbfb7790a95bc9f3c2a6519324e6e22d8b35ffb2a4167d', 'Accepted notebook identity mismatch')
    need(report['executive_report_sha256'] == '3d3f87faf9f08bf152c2940eea69d23427190b20f5d91795ac6acac154074895', 'Accepted executive report identity mismatch')
    need(report['aws_s3'].startswith('OMITTED'), 'AWS scope mismatch')


def main():
    final = ROOT / 'output/reports/final_integrated_qa.json'
    report = read(final)
    validate_final(report)
    print('Accepted integrated QA and documented business KPIs | PASS')
    before = sha(final)
    count = verify_manifest(ROOT, report['artifact_sha256'])
    print(f'All {count} accepted upstream fingerprints | PASS')
    print(f'Documentation and screenshots: {verify_manifest(ROOT, DOCS)} fingerprints | PASS')
    links = verify_links(ROOT, DOCS)
    print(f'Relative documentation links: {links} | PASS')
    need(sha(ROOT/'notebooks/streaming_business_analytics.ipynb') == report['notebook_sha256'], 'Notebook changed')
    need(sha(ROOT/'output/reports/executive_decision_report.md') == report['executive_report_sha256'], 'Executive report changed')
    need(sha(final) == before, 'Integrated report changed')
    print('Accepted notebook, report and integrated evidence preserved | PASS')
    receipt = dict(overall_status='PASS', verified_at_utc=datetime.now(timezone.utc).isoformat(), integrated_qa_sha256=before, upstream_files_verified=count, documentation_sha256=DOCS, local_links_verified=links, readme_words=len((ROOT/'README.md').read_text(encoding='utf-8').split()), publication_privacy_review='PENDING STEP 5.8')
    dest = ROOT/'output/reports/documentation_qa.json'
    temp = dest.with_suffix('.json.tmp')
    temp.write_text(json.dumps(receipt, indent=2), encoding='utf-8')
    temp.replace(dest)
    print('Report:', dest)
    print('===== PROJECT DOCUMENTATION QA: PASS =====')


DOCS = {'README.md': 'ea6a4663720201d10f03fda5765a102551720abc1505dfa456f00c21f80e98c3',
 'docs/architecture.md': 'df072508edbc947308ac6db83ef8f76fa638d3e118eb38e9426aa92beae71241',
 'docs/databricks_workflow.md': '642e3350e69efd87eebfa571dd3b27fde91e978f93f173934ad9393b7f7586ac',
 'docs/evaluation_methodology.md': '1ce15c8b7aef00d23c7db5426e5526e8e66fbd5ca2cc8d4289f70ff93933f31d',
 'docs/images/continuous_live.png': 'b63f361467b1995097a6fd59e3b7f936524f79cabb656fb65201a38f8205660e',
 'docs/images/launcher_stopped.png': '2823c37375ca6b823a1adaf905bcab2976862885c5fc8bdece5abd81da2193db',
 'docs/images/value_spike.png': '1222c53f0a7a684362424e02feb768edd544e12e5a16015815b362ab2640cb61',
 'docs/pipeline_runbook.md': '3b99ae335acadcbada31fd4a0ae37884eecdba0732fd0b6d159e5595c8e213c4'}

if __name__ == "__main__":
    main()
