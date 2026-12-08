"""HEAD experiment entry point; public receipts only, no private PKI export."""
import base64,hashlib,json,os,subprocess,sys,time,uuid
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
def emit(files):
    payload={str(p.relative_to(ROOT)):base64.b64encode(p.read_bytes()).decode() for p in files if p.is_file() and p.stat().st_size<=16*1024*1024}
    if sum(len(v) for v in payload.values())>32*1024*1024: raise ValueError('public evidence frame limit')
    print('REALITY_BUNDLE_BEGIN',flush=True); print(json.dumps(payload),flush=True); print('REALITY_BUNDLE_END',flush=True)
def main():
    mode=sys.argv[1]; out=ROOT/'artifacts/reality';out.mkdir(parents=True,exist_ok=True)
    if mode=='ablation-context-diagnostic':
        results=[]
        for args in (['--self-test'],*(['--mode','contextinspect','--state','artifacts/reality/ablation-cli-03','--amendment-sha','1e7094d4a04aa10e3a7e0da4c8ab13865be1a48bafe71229f3c5e866b6012430','--role',role,'--timeout','30'] for role in ('worker','judge'))):
            r=subprocess.run([sys.executable,'tools/reality/ablation_diagnostic.py',*args],cwd=ROOT,capture_output=True,text=True,timeout=150)
            results.append(dict(args=args,code=r.returncode,stdout=r.stdout,stderr=r.stderr))
        p=out/'ablation-context-diagnostic.json';p.write_text(json.dumps(dict(results=results),indent=2)+'\n');emit([p]);return 0 if all(r['code']==0 for r in results) else 2
    if mode=='final-diagnostics':
        sys.path.insert(0,str(ROOT/'tools/reality'));from task import execute
        sys.path.insert(0,str(ROOT/'tools/audit'));from common import go_env
        go,env=go_env();env['GOMAXPROCS']='2'
        target=out/'api-current-diagnostic.json'
        api=execute([go,'run','./tools/contracts','-baseline',str(target),'-write-baseline'],env,180)
        original=json.loads((ROOT/'audit/public-api.json').read_text());current=json.loads(target.read_text()) if target.exists() else {}
        result=dict(api_command=api,changes={k:dict(before=v,after=current.get(k)) for k,v in original.items() if current.get(k)!=v},recovery=execute([go,'test','-race','-p','2','-count=1','-run=^TestRecoveryActionRouteMetadataScope$','./pkg/runtime/resilience'],env,180))
        p=out/'final-diagnostics.json';p.write_text(json.dumps(result,indent=2)+'\n');emit([p])
        return int(api['code'] or result['recovery']['code'])
    if mode=='architecture-compare':
        from importlib.util import spec_from_file_location,module_from_spec
        spec=spec_from_file_location('strict_compare',ROOT/'tools/reality/compare.py');module=module_from_spec(spec);spec.loader.exec_module(module)
        report=out/"network-20261207T120412Z-1827a351/report.json"
        result=module.compare(report,security_report=out/'architecture-security.json',build_receipt=out/'architecture-build.json')
        p=out/'architecture-comparison.json';p.write_text(json.dumps(result,indent=2)+'\n');emit([p]);return 0
    if mode=='elastic-wave05-recovery':
        state=out/'elastic-wave05-recovery'
        command=[sys.executable,'tools/reality/elastic.py','run','reality/wave-05-recovery.json','--state',str(state),'--max-running','64','--probe-jobs','20','--refresh','10','--probe-timeout','15','--max-seconds','600']
        r=subprocess.run(command,cwd=ROOT,timeout=660)
        emit([state/'report.json',*sorted((state/'objects').glob('*'))]);return r.returncode
    if mode in ('elastic-wave07','elastic-wave08','elastic-wave09'):
        state=out/mode
        manifest=ROOT/('reality/wave-'+mode.removeprefix('elastic-wave')+'.json')
        value=json.loads(manifest.read_text())
        sys.path.insert(0,str(ROOT/'tools/reality'));import elastic
        missing=sorted(set(__import__('control').required_inputs(value['tasks']))-set(value['source']['files']))
        if missing:raise ValueError('missing required inputs: '+str(missing))
        source_root=(manifest.parent/value['source'].get('root','.')).resolve()
        for name in value['source']['files']:
            if name.endswith('.py'):compile((source_root/name).read_bytes(),name,'exec')
        archive=elastic.snapshot(value['source'],manifest.parent);value['source']['digest']=hashlib.sha256(archive).hexdigest();manifest.write_text(json.dumps(value,indent=2)+'\n')
        command=[sys.executable,'tools/reality/elastic.py','run',str(manifest),'--state',str(state),'--max-running','64','--probe-jobs','20','--refresh','10','--probe-timeout','15','--max-seconds','900']
        r=subprocess.run(command,cwd=ROOT,timeout=960)
        emit([state/'report.json',*sorted((state/'objects').glob('*'))]);return r.returncode
    if mode=='cli-layout':
        entry=Path('/usr/local/bin/codex');target=entry.resolve(strict=True)
        files=[]
        for parent in [target.parent,*list(target.parents)[:5]]:
            package=parent/'package.json'
            if package.is_file():
                v=json.loads(package.read_text());files.append(dict(directory=str(parent),name=v.get('name'),version=v.get('version')))
        p=out/'cli-layout.json';p.write_text(json.dumps(dict(entry=str(entry),target=str(target),bytes=target.stat().st_size,sha256=hashlib.sha256(target.read_bytes()).hexdigest(),first_line=target.read_bytes().splitlines()[0][:200].decode(errors='replace'),packages=files),indent=2)+'\n');emit([p]);return 0
    if mode=='ablation-gates-v4':
        state=out/'ablation-cli-04';results=[]
        script=[sys.executable,'tools/reality/ablation_cli.py']
        def call(args,timeout=180):
            r=subprocess.run(script+args,cwd=ROOT,capture_output=True,text=True,timeout=timeout)
            results.append(dict(args=args,code=r.returncode,stdout=r.stdout,stderr=r.stderr))
            p=out/'ablation-cli-gates-v4.json';p.write_text(json.dumps(dict(results=results),indent=2)+'\n')
            emit([p,*sorted(state.glob('*.json'))]);return r.returncode
        if call(['self-test']):return 2
        if call(['register','--state',str(state),'--catalog','.reality-input/cli-model-catalog.json','--worker-model','gpt-5.6-luna','--judge-model','gpt-6-luna','--effort','high']):return 2
        registered=hashlib.sha256((state/'amendment.json').read_bytes()).hexdigest()
        common=['--state',str(state),'--amendment-sha',registered]
        if call(['check',*common],360):return 2
        return call(['capability',*common,'--allow-inference'],360)
    if mode=='ablation-gates-v3':
        state=out/'ablation-cli-03';results=[]
        script=[sys.executable,'tools/reality/ablation_cli.py']
        def call(args,timeout=180):
            r=subprocess.run(script+args,cwd=ROOT,capture_output=True,text=True,timeout=timeout)
            results.append(dict(args=args,code=r.returncode,stdout=r.stdout,stderr=r.stderr))
            p=out/'ablation-cli-gates-v3.json';p.write_text(json.dumps(dict(results=results),indent=2)+'\n')
            emit([p,*sorted(state.glob('*.json'))]);return r.returncode
        if call(['self-test']):return 2
        if call(['register','--state',str(state),'--catalog','.reality-input/cli-model-catalog.json','--worker-model','gpt-5.6-luna','--judge-model','gpt-6-luna','--effort','medium']):return 2
        registered=hashlib.sha256((state/'amendment.json').read_bytes()).hexdigest()
        common=['--state',str(state),'--amendment-sha',registered]
        if call(['check',*common],360):return 2
        return call(['capability',*common,'--allow-inference'],360)
    if mode=='ablation-gates-v2':
        state=out/'ablation-cli-02';results=[]
        script=[sys.executable,'tools/reality/ablation_cli.py']
        def call(args,timeout=180):
            r=subprocess.run(script+args,cwd=ROOT,capture_output=True,text=True,timeout=timeout)
            results.append(dict(args=args,code=r.returncode,stdout=r.stdout,stderr=r.stderr))
            p=out/'ablation-cli-gates-v2.json';p.write_text(json.dumps(dict(results=results),indent=2)+'\n')
            emit([p,*sorted(state.glob('*.json'))]);return r.returncode
        if call(['self-test']):return 2
        if call(['register','--state',str(state),'--catalog','.reality-input/cli-model-catalog.json','--worker-model','gpt-5.6-luna','--judge-model','gpt-6-luna','--effort','medium']):return 2
        registered=hashlib.sha256((state/'amendment.json').read_bytes()).hexdigest()
        common=['--state',str(state),'--amendment-sha',registered]
        if call(['check',*common],360):return 2
        return call(['capability',*common,'--allow-inference'],360)
    if mode=='ablation-diagnostic':
        results=[]
        for args in (['--self-test'],['--state','artifacts/reality/ablation-cli-01','--amendment-sha','74e2d7902a52ab40dcf2f892caedfee1762f56205ba04a171fe74ab866aedd5d','--timeout','30']):
            r=subprocess.run([sys.executable,'tools/reality/ablation_diagnostic.py',*args],cwd=ROOT,capture_output=True,text=True,timeout=150)
            results.append(dict(args=args,code=r.returncode,stdout=r.stdout,stderr=r.stderr))
            if r.returncode:break
        p=out/'ablation-cli-diagnostic.json';p.write_text(json.dumps(dict(results=results),indent=2)+'\n');emit([p]);return 0 if all(r['code']==0 for r in results) else 2
    if mode=='ablation-diagnostic-v2':
        results=[]
        for args in (['--self-test'],['--mode','v2inspect','--state','artifacts/reality/ablation-cli-02','--amendment-sha','767df6ebf0b5c1233a330d17de2c8d5d7806967574b6e6bfab54b4602a515d29','--timeout','30']):
            r=subprocess.run([sys.executable,'tools/reality/ablation_diagnostic.py',*args],cwd=ROOT,capture_output=True,text=True,timeout=150)
            results.append(dict(args=args,code=r.returncode,stdout=r.stdout,stderr=r.stderr))
            if r.returncode:break
        p=out/'ablation-cli-diagnostic-v2.json';p.write_text(json.dumps(dict(results=results),indent=2)+'\n');emit([p]);return 0 if all(r['code']==0 for r in results) else 2
    if mode=='hotspot-observations':
        r=subprocess.run([sys.executable,'tools/reality/task.py','hotspot-observations'],cwd=ROOT,capture_output=True,text=True,timeout=300)
        p=out/'hotspot-observations-command.json';p.write_text(json.dumps(dict(code=r.returncode,stdout=r.stdout,stderr=r.stderr),indent=2)+'\n')
        emit([p,out/'task-hotspot-observations.json']);return r.returncode
    if mode=='lab-final':
        results=[]
        for check in ('lab','build-lab'):
            r=subprocess.run([sys.executable,'tools/reality/task.py',check],cwd=ROOT,capture_output=True,text=True,timeout=480)
            results.append(dict(mode=check,code=r.returncode,stdout=r.stdout,stderr=r.stderr))
            emit([out/('task-'+check+'.json')])
            if r.returncode:return r.returncode
        emit([out/'fabric-lab',out/'fabric-pki']);return 0
    if mode=='architecture-gates':
        import datetime,socket
        sys.path.insert(0,str(ROOT/'tools/reality'))
        from network import source_inventory
        from task import execute
        sys.path.insert(0,str(ROOT/'tools/audit'));from common import go_env
        now=lambda:datetime.datetime.now(datetime.timezone.utc).isoformat()
        go,env=go_env();env['GOMAXPROCS']='2'
        before=source_inventory(ROOT);started=now();builds=[]
        dest=out/'architecture-build';dest.mkdir(exist_ok=True)
        command=[go,'build','-p','2','-trimpath','-ldflags=-s -w','-o',str(dest/'fabric-lab'),'./cmd/fabric-lab']
        builds.append(execute(command,env,180))
        builds.append(execute([go,'build','-p','2','-trimpath','-ldflags=-s -w','-o',str(dest/'fabric-pki'),'./tools/reality/pki.go'],env,180))
        ended=now();sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
        build=dict(schema=1,kind='fabric-reality-build',hostname=socket.gethostname(),started_at=started,ended_at=ended,command=command,result=dict(code=0 if all(r['code']==0 for r in builds) else 1),build_results=builds,source_sha256=before['sha256'],executable_sha256=sha(dest/'fabric-lab') if (dest/'fabric-lab').exists() else None,pki_helper_sha256=sha(dest/'fabric-pki') if (dest/'fabric-pki').exists() else None)
        security_command=[go,'test','-race','-p','2','-count=1','-timeout=180s','./internal/realitylab','./cmd/fabric-lab']
        security=dict(command=security_command,hostname=socket.gethostname(),started_at=now(),source_receipt={v['path']:v['sha256'] for v in before['files']},result=execute(security_command,env,240))
        after=source_inventory(ROOT);stable=before==after
        matched=(build['executable_sha256']==sha(ROOT/'.reality-input/bin/fabric-lab') and build['pki_helper_sha256']==sha(ROOT/'.reality-input/bin/fabric-pki'))
        build.update(source_unchanged_during_execution=stable,measured_prebuilt_bytes_match_rebuild=matched)
        if not stable or not matched:build['result']['code']=1
        for name,value in [('architecture-build.json',build),('architecture-security.json',security)]:
            p=out/name;p.write_text(json.dumps(value,indent=2)+'\n');emit([p])
        return 0 if build['result']['code']==0 and security['result']['code']==0 else 1
    if mode=='build-helper':
        sys.path.insert(0,str(ROOT/'tools/audit'))
        from common import go_env
        go,env=go_env();start=time.monotonic()
        command=[go,'build','-p','2','-trimpath','-ldflags=-s -w','-o','artifacts/reality/fabric-pki','./tools/reality/pki.go']
        r=subprocess.run(command,cwd=ROOT,env=env,capture_output=True,text=True,timeout=180)
        binary=out/'fabric-pki';p=out/'build-helper.json'
        p.write_text(json.dumps(dict(command=command,code=r.returncode,stdout=r.stdout,stderr=r.stderr,seconds=time.monotonic()-start,source_sha256=hashlib.sha256((ROOT/'tools/reality/pki.go').read_bytes()).hexdigest(),binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest() if r.returncode==0 else None),indent=2)+'\n')
        emit([p]+([binary] if r.returncode==0 else []));return r.returncode
    if mode=='forward':
        for name in ('fabric','fabric-pki'):os.chmod(ROOT/'.reality-input/bin'/name,0o700)
        check=subprocess.run([sys.executable,'tools/reality/forward_network.py','--self-test'],cwd=ROOT,capture_output=True,text=True,timeout=120)
        p=out/'forward-network-selftest.json';p.write_text(json.dumps(dict(code=check.returncode,stdout=check.stdout,stderr=check.stderr),indent=2)+'\n');emit([p])
        if check.returncode:return check.returncode
        target=out/('forward-network-'+time.strftime('%Y%m%dT%H%M%SZ',time.gmtime())+'-'+uuid.uuid4().hex[:8])
        sha=lambda p:hashlib.sha256((ROOT/p).read_bytes()).hexdigest()
        command=[sys.executable,'tools/reality/forward_network.py','--data-transport','ssh-forward','--fabric-sha256',sha('.reality-input/bin/fabric'),'--pki-sha256',sha('.reality-input/bin/fabric-pki'),'--channel-sha256',sha('pkg/runtime/tunnel/channel.go'),'--pki-helper','.reality-input/bin/fabric-pki','--out',str(target)]
        print(json.dumps(dict(event='forward_network_started',out=str(target),command=command)),flush=True)
        result=subprocess.run(command,cwd=ROOT,timeout=1080)
        emit([target/'receipt.json'])
        return result.returncode
    if mode=='network':
        for name in ('fabric-lab','fabric-pki'):os.chmod(ROOT/'.reality-input/bin'/name,0o700)
        check=subprocess.run([sys.executable,'tools/reality/network.py','--self-test'],cwd=ROOT,capture_output=True,text=True,timeout=90)
        receipt=dict(code=check.returncode,stdout=check.stdout,stderr=check.stderr)
        p=out/'network-selftest.json';p.write_text(json.dumps(receipt,indent=2)+'\n');emit([p])
        if check.returncode:return check.returncode
        target=out/('network-'+time.strftime('%Y%m%dT%H%M%SZ',time.gmtime())+'-'+uuid.uuid4().hex[:8])
        command=[sys.executable,'tools/reality/network.py','--data-transport','ssh-forward','--binary','.reality-input/bin/fabric-lab','--pki-helper','.reality-input/bin/fabric-pki','--out',str(target),'--deadline-seconds','1800']
        print(json.dumps(dict(event='network_started',out=str(target),command=command)),flush=True)
        result=subprocess.run(command,cwd=ROOT,timeout=2040)
        emit([target/'report.json',target/'checkpoint.json',target/'plan.json',*sorted((target/'tasks').glob('*.json'))])
        return result.returncode
    if mode=='preflight':
        results=[]
        for args in (['--self-test'],[]):
            r=subprocess.run([sys.executable,'tools/reality/ablation_preflight.py',*args],cwd=ROOT,capture_output=True,text=True,timeout=120)
            results.append(dict(args=args,code=r.returncode,stdout=r.stdout,stderr=r.stderr))
            if args and r.returncode:break
        p=out/'ablation-preflight.json';p.write_text(json.dumps(dict(results=results),indent=2)+'\n');emit([p]);return 0 if all(r['code']==0 for r in results) else 2
    raise ValueError('unknown mode')
if __name__=='__main__':sys.exit(main())
