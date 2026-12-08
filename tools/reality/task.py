"""Receipt-producing cluster checks. Run only through the authorized offload path."""
import argparse, hashlib, json, os, resource, socket, subprocess, sys, time
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'tools/audit'))
from common import go_env

def execute(argv, env, timeout=420):
    start=time.monotonic(); usage=resource.getrusage(resource.RUSAGE_CHILDREN)
    try:
        result=subprocess.run(argv,cwd=ROOT,env=env,capture_output=True,text=True,timeout=timeout)
        value=dict(code=result.returncode,stdout=result.stdout,stderr=result.stderr)
    except subprocess.TimeoutExpired as error:
        def text(value): return value.decode(errors='replace') if isinstance(value,bytes) else value or ''
        value=dict(code=124,stdout=text(error.stdout),stderr=text(error.stderr)+'\ncommand timeout')
    after=resource.getrusage(resource.RUSAGE_CHILDREN)
    value.update(command=argv,seconds=time.monotonic()-start,child_cpu_seconds=after.ru_utime+after.ru_stime-usage.ru_utime-usage.ru_stime,max_child_rss_kib=after.ru_maxrss)
    return value

def snapshot_go_env():
    # Source snapshots do not carry Git metadata.
    go,env=go_env()
    env['GOFLAGS']=(env.get('GOFLAGS','')+' -buildvcs=false').strip()
    return go,env

def main():
    mode=sys.argv[1]; out=ROOT/'artifacts/reality'/('task-'+mode+'.json'); out.parent.mkdir(parents=True,exist_ok=True)
    report=dict(schema_version=1,mode=mode,hostname=socket.gethostname(),started_at=time.time(),affinity_cpus=sorted(os.sched_getaffinity(0)),requested_gomaxprocs=os.environ.get('GOMAXPROCS'),source_receipt={p.relative_to(ROOT).as_posix():hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted([*ROOT.rglob('*.go'),*([ROOT/'go.mod'] if (ROOT/'go.mod').is_file() else [])])},results=[])
    code=1
    try:
        if mode=='python-check':
            for directory in ('tools/audit','tools/reality'):
                report['results'].append(execute([sys.executable,'-m','unittest','discover','-s',directory,'-p','test_*.py','-v'],dict(os.environ),180))
        elif mode=='launcher-check':
            report['results'].append(execute([sys.executable,'-m','unittest','discover','-s','tools/reality','-p','test_task.py','-v'],dict(os.environ),60))
        elif mode=='scheduler-affinity':
            report['results'].append(execute([sys.executable,'tools/audit/run.py','scheduler-affinity'],dict(os.environ),240))
        elif mode=='elastic':
            report['results'].append(execute([sys.executable,'-m','unittest','discover','-s','tools/reality','-p','test_elastic.py','-v'],dict(os.environ),120))
        elif mode=='harness-check':
            for name,args in [('control',['-m','unittest','discover','-s','tools/reality','-p','test_control.py','-v']),('forward',['tools/reality/forward_network.py','--self-test']),('network',['tools/reality/network.py','--self-test']),('compare',['-m','unittest','discover','-s','tools/reality','-p','test_compare.py','-v'])]:
                report['results'].append(execute([sys.executable,*args],dict(os.environ),120))
        elif mode=='invariants':
            report['results'].append(execute([sys.executable,'-m','unittest','discover','-s','tools/reality','-p','test_invariants.py','-v'],dict(os.environ),120))
            report['results'].append(execute([sys.executable,'tools/reality/invariants.py'],dict(os.environ),180))
        elif mode.startswith('mutation-'):
            case=mode.removeprefix('mutation-')
            report['results'].append(execute([sys.executable,'tools/reality/regression_mutations.py','--self-test'],dict(os.environ),60))
            if report['results'][-1]['code']==0:
                go,env=snapshot_go_env()
                report['results'].append(execute([sys.executable,'tools/reality/regression_mutations.py','--case',case,'--go',go,'--cpus',os.environ.get('GOMAXPROCS','1'),'--race'],env,420))
        else:
            go,env=snapshot_go_env(); env['GOMAXPROCS']=os.environ.get('GOMAXPROCS','2'); jobs=str(max(1,int(env['GOMAXPROCS'])))
            groups={'transport':['./pkg/runtime/transport/...','./pkg/runtime/tunnel'], 'api':['./pkg/runtime/api'], 'forward':['./pkg/runtime/forward','./cmd/fabric'], 'lab':['./internal/realitylab','./cmd/fabric-lab'], 'security':['./pkg/runtime/security','./pkg/runtime/control','./cmd/fabricd']}
            if mode=='partition':
                index,count=map(int,sys.argv[2:])
                if not 0<=index<count<=64:raise ValueError('invalid package partition')
                listing=execute([go,'list','./...'],env);report['results'].append(listing)
                packages=sorted(listing['stdout'].splitlines())[index::count]
                if listing['code']==0 and packages:report['results'].append(execute([go,'test','-race','-p',jobs,'-count=1','-timeout=180s',*packages],env,600))
                else:raise ValueError('package listing failed or empty partition')
            elif mode=='fuzz':
                package,target=sys.argv[2:]
                import re
                if not re.fullmatch(r'\./(?:pkg/runtime|internal)/[a-z0-9_/]+',package) or not re.fullmatch(r'Fuzz[A-Za-z0-9_]+',target):raise ValueError('unsafe fuzz selector')
                report['results'].append(execute([go,'test','-p',jobs,'-run=^$','-fuzz=^'+target+'$','-fuzztime=10s','-parallel=2',package],env,90))
            elif mode=='packages':
                packages=sys.argv[2:]
                if not packages or any((p!='./tools/contracts' and p!='./pkg/runtime' and not p.startswith('./pkg/runtime/')) or '..' in p for p in packages): raise ValueError('unsafe package set')
                report['results'].append(execute([go,'test','-race','-p',jobs,'-count=1','-timeout=180s',*packages],env,600))
            elif mode in groups:
                report['results'].append(execute([go,'test','-race','-p',jobs,'-count=1','-timeout=180s',*groups[mode]],env))
            elif mode=='rest':
                listing=execute([go,'list','./...'],env); report['results'].append(listing)
                if listing['code']==0:
                    excluded=('pkg/runtime/transport','pkg/runtime/tunnel','pkg/runtime/api','pkg/runtime/forward','cmd/fabric','internal/realitylab')
                    packages=[p for p in listing['stdout'].splitlines() if not any(p.split('github.com/fabric/fabric-runtime/')[-1]==x or p.split('github.com/fabric/fabric-runtime/')[-1].startswith(x+'/') for x in excluded)]
                    report['results'].append(execute([go,'test','-race','-p',jobs,'-count=1','-timeout=180s',*packages],env,600))
            elif mode=='scheduler-fuzz':
                report['results'].append(execute([go,'test','-p',jobs,'-run=^$','-fuzz=^FuzzShardedQueueConservesTasks$','-fuzztime=30s','-parallel=2','./pkg/runtime/scheduler'],env,120))
            elif mode in ('membership-fuzz','acceleration-fuzz','health-fuzz','recovery-fuzz'):
                target,package={'membership-fuzz':('FuzzMembershipSelectionAlwaysReturnsAnEligibleNode','distributed'),'acceleration-fuzz':('FuzzSoftwareCopyFallbackOwnership','acceleration'),'health-fuzz':('FuzzHealthPropertiesObservationState','observability'),'recovery-fuzz':('FuzzRecoveryUnavailableCannotClaimSuccess','resilience')}[mode]
                report['results'].append(execute([go,'test','-p',jobs,'-run=^$','-fuzz=^'+target+'$','-fuzztime=20s','-parallel=2','./pkg/runtime/'+package],env,90))
            elif mode=='hotspot-observations':
                report['results'].append(execute([go,'test','-race','-p',jobs,'-count=1','-timeout=180s','-run=^TestSensorsProperty','-v','./pkg/runtime/hotspot'],env,240))
            elif mode=='contracts':
                report['results'].append(execute([go,'run','./tools/contracts'],env,180))
            elif mode=='security-fuzz':
                report['results'].append(execute([go,'test','-p',jobs,'-run=^$','-fuzz=^FuzzZTEngineRequestIsolation$','-fuzztime=30s','-parallel=2','./pkg/runtime/security'],env,120))
            elif mode=='tunnel-stress':
                report['results'].append(execute([go,'test','-race','-p',jobs,'-count=20','-timeout=180s','./pkg/runtime/tunnel'],env,240))
            elif mode=='vet':
                report['results'].append(execute([go,'vet','-p',jobs,'./...'],env))
            elif mode=='profile-forward':
                report['results'].append(execute([go,'test','-p',jobs,'-count=20','-run=^(TestTLSForwardMultiMiBAfterHalfClose|TestTLSForwardConcurrentStreamsWithAdmission)$','-timeout=180s','-o','artifacts/reality/forward-profile.test','-cpuprofile=artifacts/reality/forward-cpu.pprof','-memprofile=artifacts/reality/forward-mem.pprof','./pkg/runtime/forward'],env,240))
                if report['results'][-1]['code']==0:
                    for name in ('cpu','mem'):
                        report['results'].append(execute([go,'tool','pprof','-top','-nodecount=25','artifacts/reality/forward-profile.test','artifacts/reality/forward-'+name+'.pprof'],env,60))
            elif mode in ('build-lab','build-forward'):
                name='fabric-lab' if mode=='build-lab' else 'fabric'; dest='artifacts/reality/'+name
                report['results'].append(execute([go,'build','-p',jobs,'-trimpath','-ldflags=-s -w','-o',dest,'./cmd/'+name],env))
                if report['results'][-1]['code']==0: report['binary']=dict(path=dest,bytes=(ROOT/dest).stat().st_size,sha256=hashlib.sha256((ROOT/dest).read_bytes()).hexdigest())
                if mode=='build-lab':
                    report['results'].append(execute([go,'build','-p',jobs,'-trimpath','-ldflags=-s -w','-o','artifacts/reality/fabric-pki','./tools/reality/pki.go'],env))
                    if report['results'][-1]['code']==0:
                        helper=ROOT/'artifacts/reality/fabric-pki'
                        report['pki_helper']=dict(path='artifacts/reality/fabric-pki',bytes=helper.stat().st_size,sha256=hashlib.sha256(helper.read_bytes()).hexdigest())
            else: raise ValueError('unknown task')
        code=0 if report['results'] and all(r['code']==0 for r in report['results']) else 1
    except Exception as error:
        report['exception']=type(error).__name__+': '+str(error)
    report.update(ended_at=time.time(),exit_code=code)
    out.write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps(dict(path=str(out.relative_to(ROOT)),mode=mode,exit_code=code,hostname=report['hostname'],started_at=report['started_at'],ended_at=report['ended_at'])))
    for result in report['results']:
        print(result['stdout']); print(result['stderr'],file=sys.stderr)
    return code
if __name__=='__main__': sys.exit(main())
