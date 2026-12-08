"""Reuse an already authorized worker's cached Go toolchain on HEAD, with provenance."""
import base64, concurrent.futures, hashlib, json, os, shlex, shutil, socket, subprocess, sys, tarfile, time, uuid
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'tools/reality'))
import elastic
sys.path.insert(0,str(ROOT/'tools/audit'))
from common import extract_go_archive

def main():
    version='go'+(ROOT/'go.mod').read_text().split('\ngo ')[1].split()[0]
    target=Path('/tmp/fabric-audit-tools/go');expected=target/'bin/go'
    report=dict(schema_version=1,hostname=socket.gethostname(),version=version,started_at=time.time(),origin='existing authorized cluster worker cache; not a fresh vendor attestation')
    def valid(binary):
        p=subprocess.run([str(binary),'version'],capture_output=True,text=True,timeout=15)
        return p.returncode==0 and version in p.stdout.split()
    code=1
    if expected.is_file() and valid(expected): report['reused_local']=True;code=0
    else:
        workers,diagnostics=elastic.discover(elastic.DEFAULT_STUDIOS,elastic.DEFAULT_WORKERS)
        report['registry_diagnostics']=diagnostics
        def probe(item):
            key,w=item
            if w.local: return key,None
            args=['ssh','-o','BatchMode=yes','-o','ConnectTimeout=5','-o','StrictHostKeyChecking=yes','-p',str(w.port),w.user+'@'+w.host,shlex.join([str(expected),'version'])]
            try:
                p=subprocess.run(args,capture_output=True,text=True,timeout=10)
                return key,(w if p.returncode==0 and version in p.stdout.split() else None)
            except subprocess.TimeoutExpired:return key,None
        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool: candidates=list(pool.map(probe,workers.items()))
        report['probed']=len(candidates);report['matching_workers']=[key for key,w in candidates if w]
        attempts=0
        for key,w in candidates:
            if not w:continue
            attempts+=1
            if attempts>3:break
            parent=Path('/tmp/fabric-audit-tools');parent.mkdir(exist_ok=True);temp=parent/('reality-toolchain-'+uuid.uuid4().hex);temp.mkdir(mode=0o700)
            args=['ssh','-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=5','-p',str(w.port),w.user+'@'+w.host,shlex.join(['tar','-C',str(target.parent),'-czf','-','go'])]
            archive=temp/'cached-go.tar.gz'
            with archive.open('wb') as output:
                copied=subprocess.run(args,stdout=output,stderr=subprocess.PIPE,timeout=180)
            if copied.returncode==0 and archive.stat().st_size<=256*1024*1024:
                with tarfile.open(archive) as tar:
                    extract_go_archive(tar,temp)
                if valid(temp/'go/bin/go'):
                    if target.exists():raise RuntimeError('existing invalid toolchain preserved; refusing replacement')
                    os.rename(temp/'go',target);report['copied_from']=key;report['archive_bytes']=archive.stat().st_size;report['go_binary_sha256']=hashlib.sha256(expected.read_bytes()).hexdigest();code=0;break
            report.setdefault('copy_failures',[]).append(dict(worker=key,code=copied.returncode,stderr=copied.stderr.decode(errors='replace')[-500:]))
    report.update(exit_code=code,ended_at=time.time());out=ROOT/'artifacts/reality/toolchain-head.json';out.parent.mkdir(parents=True,exist_ok=True);out.write_text(json.dumps(report,indent=2)+'\n')
    print('REALITY_BUNDLE_BEGIN');print(json.dumps({str(out.relative_to(ROOT)):base64.b64encode(out.read_bytes()).decode()}));print('REALITY_BUNDLE_END');return code
if __name__=='__main__':sys.exit(main())
