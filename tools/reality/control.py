"""HEAD-side native wave preparation; output is a bounded JSON/base64 evidence frame."""
import base64, contextlib, hashlib, io, json, socket, subprocess, sys, time
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'tools/reality'))
import elastic

def required_inputs(tasks):
    required=[]
    for task in tasks:
        command=task['argv']
        if len(command)>=3 and command[1]=='tools/reality/task.py':
            if command[2]=='build-lab':
                required.append('tools/reality/pki.go')
            if command[2]=='contracts':
                required.extend(['audit/public-api.json','audit/api-evolution.json','audit/format-debt.json','AGENTS.md'])
    return sorted(set(required))

def main():
    manifest_path=(ROOT/sys.argv[1]).resolve(); manifest=json.loads(manifest_path.read_text())
    report=dict(schema_version=1,hostname=socket.gethostname(),started_at=time.time(),head_resources=elastic.resource_probe())
    check=subprocess.run([sys.executable,'-m','unittest','discover','-s','tools/reality','-p','test_elastic.py','-v'],cwd=ROOT,capture_output=True,text=True,timeout=120)
    report['unit']=dict(code=check.returncode,stdout=check.stdout,stderr=check.stderr)
    code=check.returncode
    required=required_inputs(manifest['tasks'])
    missing=sorted(set(required)-set(manifest['source']['files']))
    report['missing_required_inputs']=missing
    if missing:code=1
    source_root=(manifest_path.parent/manifest['source'].get('root','.')).resolve()
    syntax=[]
    for name in manifest['source']['files']:
        if name.endswith('.py'):
            try: compile((source_root/name).read_bytes(),name,'exec'); syntax.append(dict(path=name,passed=True))
            except (SyntaxError,ValueError) as error: syntax.append(dict(path=name,passed=False,error=str(error)));code=1
    report['source_syntax_checks']=syntax
    if code==0:
        archive=elastic.snapshot(manifest['source'],manifest_path.parent)
        manifest['source']['digest']=hashlib.sha256(archive).hexdigest(); manifest_path.write_text(json.dumps(manifest,indent=2)+'\n')
        report['manifest']=manifest; report['archive_bytes']=len(archive)
        capture=io.StringIO()
        with contextlib.redirect_stdout(capture):
            code=elastic.main(['prepare-batch',str(manifest_path),'--state','artifacts/reality/waves','--probe-jobs','20','--probe-timeout','20'])
        try: report['staging']=json.loads(capture.getvalue())
        except ValueError: report['prepare_stdout']=capture.getvalue()
    report.update(exit_code=code,ended_at=time.time()); out=ROOT/'artifacts/reality'/('control-'+manifest_path.stem+'.json');out.parent.mkdir(parents=True,exist_ok=True);out.write_text(json.dumps(report,indent=2)+'\n')
    print('REALITY_BUNDLE_BEGIN');print(json.dumps({str(out.relative_to(ROOT)):base64.b64encode(out.read_bytes()).decode()}));print('REALITY_BUNDLE_END')
    print(json.dumps({'exit_code':code,'head_command':report.get('staging',{}).get('head_command')}))
    return code
if __name__=='__main__': sys.exit(main())
