"""Local launcher controls; no network or process launch from the dashboard."""
import json, os, re, time, uuid
from pathlib import Path, PureWindowsPath
from datetime import datetime, timezone

ROOT=Path(__file__).resolve().parents[1]
CONTROL=ROOT/'output'/'launcher'

def utc_now():return datetime.now(timezone.utc).isoformat()
def read_json(path):return json.loads(Path(path).read_text(encoding='utf-8'))
def write_json(path, value):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_name(path.name+'.'+uuid.uuid4().hex+'.tmp')
    try:
        with tmp.open('x',encoding='utf-8') as f:
            json.dump(value,f,allow_nan=False,indent=2);f.flush();os.fsync(f.fileno())
        for i in range(10):
            try:os.replace(tmp,path);break
            except PermissionError:
                if i==9:raise
                time.sleep(.1)
    finally:tmp.unlink(missing_ok=True)

def wsl_path(path):
    p=PureWindowsPath(path)
    if not re.fullmatch(r'[A-Za-z]:',p.drive) or not p.is_absolute():raise ValueError('Use a local Windows drive path')
    return '/mnt/'+p.drive[0].lower()+'/'+'/'.join(p.parts[1:])

def launcher_status(control=CONTROL, clock=time.time):
    try:
        s=read_json(control/'status.json')
        if 0<=clock()-s['heartbeat']<=15 and s['state'] not in ('EXITED','ERROR'):return s
    except (OSError,ValueError,KeyError,TypeError):pass
    return None

def request_matches(request,status,action):
    return (status['state']=='IDLE' and request.get('action')==action
            and request.get('launcher_id')==status['launcher_id']
            and request.get('run_id')==status['run_id'])

def restart_matches(request,status):return request_matches(request,status,'restart')

def record_pause_end(folder,paused,n,reason):
    if paused.exists():
        receipt=read_json(paused)
        assert receipt['acknowledged']==n, 'Publication count changed while paused'
        receipt.update(end_acknowledged=n,ended_at_utc=utc_now(),reason=reason)
        with (folder/'pause_receipts.jsonl').open('a',encoding='utf-8') as f:
            f.write(json.dumps(receipt)+'\n');f.flush();os.fsync(f.fileno())
        paused.unlink()

def publication_gate(folder,n,sleep=time.sleep):
    """Return False on stop; while paused, acknowledge quiescence before waiting."""
    folder=Path(folder);paused=folder/'paused.json'
    while True:
        if (folder/'failed.json').exists():raise RuntimeError('Spark failed')
        if (folder/'stop.json').exists():record_pause_end(folder,paused,n,'STOP');return False
        if not (folder/'pause.json').exists():record_pause_end(folder,paused,n,'RESUME');return True
        if not paused.exists():write_json(paused,{'acknowledged':n,'paused_at_utc':utc_now()})
        sleep(.2)
