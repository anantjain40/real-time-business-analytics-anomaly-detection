"""Verify current completed run and optional producer pause receipts."""
import json
from datetime import datetime
from continuous_contract import current,read
from continuous_final_qa import main as run_qa

def main():
    folder,cfg=current()
    if not (folder/'complete.json').exists():raise SystemExit('Stop and drain the run before QA.')
    run_qa()
    path=folder/'pause_receipts.jsonl'
    if not path.exists():print('Pause/resume receipts: none (not exercised in this run)');return
    rows=[json.loads(line) for line in path.read_text(encoding='utf-8').splitlines()]
    n=read(folder/'publisher.json')['acknowledged']
    for r in rows:
        assert 0<=r['acknowledged']==r['end_acknowledged']<=n
        assert r['reason'] in ('RESUME','STOP')
        duration=(datetime.fromisoformat(r['ended_at_utc'])-datetime.fromisoformat(r['paused_at_utc'])).total_seconds()
        assert duration>=0
        print(f"Pause {r['reason']}: {r['acknowledged']} orders held for {duration:.2f}s | PASS")
    print('===== PAUSE RECEIPTS QA: PASS =====')
if __name__=='__main__':main()
