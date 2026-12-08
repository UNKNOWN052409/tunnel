"""Read-only repository/environment reconstruction, executed by ms-offload."""
import base64, hashlib, json, os, platform, resource, shutil, socket, subprocess, sys, time
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'artifacts/reality'
OUT.mkdir(parents=True, exist_ok=True)
def run(args, timeout=120, env=None):
    start=time.monotonic()
    try:
        p=subprocess.run(args,cwd=ROOT,text=True,capture_output=True,timeout=timeout,env=env)
        return {'args':args,'code':p.returncode,'stdout':p.stdout,'stderr':p.stderr,'seconds':time.monotonic()-start}
    except Exception as e:
        return {'args':args,'code':124,'error':str(e),'seconds':time.monotonic()-start}
def read(p):
    try:return Path(p).read_text().strip()
    except OSError:return None
def bundle(paths):
    print('REALITY_BUNDLE_BEGIN',flush=True)
    print(json.dumps({str(p.relative_to(ROOT)):base64.b64encode(p.read_bytes()).decode() for p in paths}),flush=True)
    print('REALITY_BUNDLE_END',flush=True)
def main():
    tools=['go','git','gh','msc','mscompute','ssh','iperf3','tc','ip','bwrap','codex','claude','opencode','agent-reach','mcporter','perf','strace','rustc']
    env={'hostname':socket.gethostname(),'platform':platform.platform(),'cpu_reported':os.cpu_count(),'cpu_affinity':sorted(os.sched_getaffinity(0)),'cpu_max':read('/sys/fs/cgroup/cpu.max'),'memory_max':read('/sys/fs/cgroup/memory.max'),'pids_max':read('/sys/fs/cgroup/pids.max'),'limits':{k:resource.getrlimit(getattr(resource,k)) for k in ['RLIMIT_NOFILE','RLIMIT_NPROC','RLIMIT_AS']},'meminfo':read('/proc/meminfo'),'capabilities':{k:next((x for x in (read('/proc/self/status') or '').splitlines() if x.startswith(k+':')),None) for k in ['CapEff','Seccomp']},'tools':{k:shutil.which(k) for k in tools},'model_configuration_present':{k:bool(os.environ.get(k)) for k in ['AUDIT_API_BASE','AUDIT_API_KEY','AUDIT_WORKER_MODEL','AUDIT_JUDGE_MODEL','OPENAI_API_KEY','ANTHROPIC_API_KEY']},'network':{'interfaces':{p.name:{key:read(p/key) for key in ['mtu','operstate','speed']} for p in Path('/sys/class/net').iterdir()},'tun_device':Path('/dev/net/tun').exists(),'mptcp_enabled':read('/proc/sys/net/mptcp/enabled')},'scope':'One actually selected cluster node; no claim of summed capacity or measured bandwidth'}
    if env['tools']['agent-reach']:env['agent_reach']=run(['agent-reach','doctor','--json'],30)
    g=['git','--git-dir='+str(ROOT/'.reality-input/history'),'--work-tree='+str(ROOT)]
    history={'head':run(g+['rev-parse','HEAD']),'branch':run(g+['symbolic-ref','--short','HEAD']),'status':run(g+['status','--porcelain=v1','--untracked-files=all']),'diff':run(g+['diff','--stat']),'log':run(g+['log','--format=%H %aI %s','-n','30']),'fetch':run(g+['fetch','--no-tags','origin'],180)}
    if history['fetch']['code']==0:
        history['origin_head']=run(g+['rev-parse','origin/main'])
        history['ahead_behind']=run(g+['rev-list','--left-right','--count','HEAD...origin/main'])
        history['upstream_changes']=run(g+['log','--format=%H %aI %s','HEAD..origin/main'])
    history['deployment']='No deployment endpoint or production state supplied; not inferred from a build.'
    inventory=[]
    for p in sorted(ROOT.rglob('*')):
        rel=p.relative_to(ROOT)
        if any(part in {'.git','.omc','.audit-input','.audit-work','.reality-input','artifacts','__pycache__'} for part in rel.parts) or not p.is_file():continue
        data=p.read_bytes(); kind='test' if p.name.endswith('_test.go') else 'source' if p.suffix=='.go' else 'tool' if p.suffix=='.py' else 'reference-or-data'
        record={'path':rel.as_posix(),'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest(),'kind':kind}
        if p.suffix=='.go':
            import re
            text=data.decode('utf-8-sig');record['package']=next(iter(re.findall(r'^package (\w+)',text,re.M)),None);record['test_names']=re.findall(r'^func ((?:Test|Fuzz|Benchmark)\w+)\(',text,re.M)
        inventory.append(record)
    paths=[]
    for name,data in [('environment.json',env),('baseline-git.json',history),('inventory.json',inventory)]:
        p=OUT/name;p.write_text(json.dumps(data,indent=2)+'\n');paths.append(p)
    bundle(paths)
    print(json.dumps({'inventory_files':len(inventory),'cpu_reported':env['cpu_reported'],'affinity_count':len(env['cpu_affinity']),'cpu_max':env['cpu_max'],'fetch_code':history['fetch']['code']}),flush=True)
if __name__=='__main__':main()
