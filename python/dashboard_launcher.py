"""Windows-only supervisor. One owned Spark container per run; existing Kafka retained."""
import os, sys, time, uuid, signal, socket, subprocess, webbrowser, urllib.request
from pathlib import Path
from launcher_support import ROOT, CONTROL, write_json, read_json, wsl_path, restart_matches, request_matches, utc_now
BASE=ROOT/'output'/'continuous_demo'
URL='http://127.0.0.1:8501'

class Supervisor:
    def __init__(self):
        self.id=uuid.uuid4().hex;self.state='BOOTING';self.run_id=None;self.folder=None
        self.children={};self.exit_requested=False;self.spark_owned=False;self.message='Starting launcher'
        self.logs=CONTROL/'logs'/self.id;self.logs.mkdir(parents=True)
        self.project=wsl_path(str(ROOT))
    def status(self,state=None,message=None):
        if state is not None:self.state=state
        if message is not None:self.message=message;print(self.message,flush=True)
        write_json(CONTROL/'status.json',dict(launcher_id=self.id,state=self.state,run_id=self.run_id,heartbeat=time.time(),message=self.message,log_dir=str(self.logs)))
    def wsl(self,action,*args):
        return ['wsl.exe','-d','Ubuntu-24.04','-u','root','--exec','/bin/bash',self.project+'/scripts/launcher_wsl.sh',self.project,action,*args]
    def py(self,*args):return [sys.executable,'-u',*args]
    def spawn(self,name,args):
        if name in self.children and self.children[name].poll() is None:raise RuntimeError('Already running: '+name)
        with (self.logs/(name+'.log')).open('ab') as out:
            p=subprocess.Popen(args,cwd=ROOT,stdin=subprocess.DEVNULL,stdout=out,stderr=subprocess.STDOUT,creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)
        self.children[name]=p;return p
    def wait(self,condition,timeout,description,watch=()):
        deadline=time.monotonic()+timeout
        while True:
            self.status()
            for name in watch:
                rc=self.children[name].poll()
                if rc is not None:raise RuntimeError(f'{name} exited ({rc}) before {description}; see logs')
            if condition():return
            if time.monotonic()>deadline:raise TimeoutError(description)
            time.sleep(.5)
    def command(self,name,args,timeout):
        p=self.spawn(name,args);self.wait(lambda:p.poll() is not None,timeout,name)
        if p.returncode!=0:raise RuntimeError(f'{name} failed ({p.returncode}); see logs')
    def current(self):
        run=read_json(BASE/'current.json')['run_id']
        if len(run)!=32 or any(c not in '0123456789abcdef' for c in run):raise ValueError('Invalid run ID')
        return BASE/run,run
    def prior_check(self):
        if (BASE/'current.json').exists():
            folder,_=self.current()
            if not (folder/'complete.json').exists() or (folder/'failed.json').exists():raise RuntimeError('Previous run is unfinished or failed. Preserve it; do not initialize another run.')
    def prepare(self,auto_start=False):
        self.prior_check();self.folder=None;self.run_id=None;self.spark_owned=False
        self.status('PREPARING','Initializing isolated continuous run...')
        self.command('init-'+uuid.uuid4().hex[:8],self.py('python/continuous_publish.py','--stage','init'),90)
        self.folder,self.run_id=self.current()
        self.status('PREPARING','Starting Spark; logs are in '+str(self.logs))
        self.spark_owned=True
        self.spawn('spark',self.wsl('spark',self.run_id))
        self.wait(lambda:(self.folder/'ready.json').exists(),240,'Spark readiness',('spark','ui'))
        self.spawn('producer',self.py('python/continuous_publish.py','--stage','publish'))
        self.wait(lambda:(self.folder/'armed.json').exists(),60,'producer readiness',('producer','spark','ui'))
        self.status('ARMED','Ready: use Start in the Continuous Live page.')
        if auto_start and not self.exit_requested:write_json(self.folder/'start.json',{'requested_at_utc':utc_now(),'origin':'launcher_restart'})
    def health(self):
        try:
            with urllib.request.urlopen(URL+'/_stcore/health',timeout=1) as r:return r.status==200
        except (OSError,ValueError):return False
    def stop_request(self):
        if self.folder is not None and not (self.folder/'complete.json').exists():
            write_json(self.folder/'stop.json',{'requested_at_utc':utc_now(),'origin':'launcher_shutdown'})
    def main(self):
        self.prior_check()
        with socket.socket() as sock:
            try:sock.bind(('127.0.0.1',8501))
            except OSError as e:raise RuntimeError('Port 8501 is in use. Stop the previous Streamlit terminal (Ctrl+C), then relaunch.') from e
        self.status('BOOTING','Starting existing Docker and Kafka services in Ubuntu...')
        self.command('broker',self.wsl('broker'),240)
        self.spawn('ui',self.py('-m','streamlit','run','app.py','--server.address','127.0.0.1','--server.port','8501','--server.headless','true','--theme.base','light','--theme.primaryColor','#285943','--theme.backgroundColor','#FAF7ED','--theme.secondaryBackgroundColor','#FFFDF7','--theme.textColor','#28382F'))
        self.wait(self.health,60,'Streamlit health',('ui',))
        webbrowser.open(URL+'/Continuous_Live')
        self.prepare()
        shutdown_deadline=None;drain_deadline=None
        while True:
            self.status()
            if self.children['ui'].poll() is not None:self.exit_requested=True
            if (self.folder/'failed.json').exists():raise RuntimeError(str(read_json(self.folder/'failed.json')))
            done=(self.folder/'complete.json').exists()
            if self.exit_requested:
                if shutdown_deadline is None:shutdown_deadline=time.monotonic()+180;self.stop_request()
                if not done and time.monotonic()>shutdown_deadline:raise TimeoutError('Shutdown drain timed out')
            if done:
                # Wait for both processes to actually exit before allowing another run.
                self.wait(lambda:all(self.children[k].poll() is not None for k in ('producer','spark')),30,'child shutdown')
                if any(self.children[k].returncode!=0 for k in ('producer','spark')):raise RuntimeError('Child exit failure after completion')
                self.spark_owned=False
                if self.state!='IDLE':self.status('IDLE','Run stopped and drained. Restart from the dashboard or close launcher with Ctrl+C.')
                if self.exit_requested:break
                try:r=read_json(CONTROL/'restart.json')
                except (OSError,ValueError):r={}
                status=dict(state=self.state,launcher_id=self.id,run_id=self.run_id)
                if request_matches(r,status,'exit'):break
                if restart_matches(r,status):
                    self.prepare(auto_start=True);drain_deadline=None
            else:
                if self.children['producer'].poll() is not None and not (self.folder/'publisher.json').exists():raise RuntimeError('Producer exited without completion evidence')
                if self.children['spark'].poll() is not None and not (self.folder/'complete.json').exists():raise RuntimeError('Spark exited without completion evidence')
                if (self.folder/'stop.json').exists() or (self.folder/'publisher.json').exists():
                    if drain_deadline is None:drain_deadline=time.monotonic()+180
                    if time.monotonic()>drain_deadline:raise TimeoutError('Stop/drain timed out')
                    if self.state!='DRAINING':self.status('DRAINING','Draining acknowledged Kafka messages...')
                elif (self.folder/'start.json').exists() and self.state!='RUNNING':self.status('RUNNING','Continuous feed active (pause/resume available).')
            time.sleep(.5)
    def cleanup(self,failed):
        if failed:
            self.stop_request()
            # Only terminate owned children, never Kafka/WSL or prior checkpoints.
            p=self.children.get('producer')
            if p and p.poll() is None:
                try:p.wait(timeout=30)
                except subprocess.TimeoutExpired:p.terminate()
            if self.spark_owned and self.run_id:
                try:subprocess.run(self.wsl('stop-owned',self.run_id),cwd=ROOT,timeout=40,check=False)
                except (OSError,subprocess.TimeoutExpired):pass
        for p in self.children.values():
            if p.poll() is None:p.terminate()
        for p in self.children.values():
            try:p.wait(timeout=10)
            except subprocess.TimeoutExpired:p.kill()
        self.status('ERROR' if failed else 'EXITED','Launcher closed; Kafka retained. Logs: '+str(self.logs))

def main():
    if os.name!='nt':raise SystemExit('Run Start_Dashboard.bat on Windows.')
    import msvcrt
    CONTROL.mkdir(parents=True,exist_ok=True)
    with (CONTROL/'launcher.lock').open('a+b') as lock:
        if lock.seek(0,2)==0:lock.write(b'0');lock.flush()
        lock.seek(0)
        try:msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        except OSError:raise SystemExit('Another launcher is already running.')
        s=Supervisor();failed=False
        signal.signal(signal.SIGINT,lambda *_:setattr(s,'exit_requested',True))
        if hasattr(signal,'SIGBREAK'):signal.signal(signal.SIGBREAK,lambda *_:setattr(s,'exit_requested',True))
        try:s.main()
        except Exception as e:
            failed=True;print(f'LAUNCHER ERROR: {e}',flush=True)
        finally:s.cleanup(failed)
        if failed:raise SystemExit(1)
if __name__=='__main__':main()
