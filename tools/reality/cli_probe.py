import base64,json,os,shutil,subprocess,tempfile,time
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
def main():
 codex=shutil.which('codex');report=dict(schema=1,started_at=time.time(),codex=codex,actual_model_calls=0)
 with tempfile.TemporaryDirectory(prefix='fabric-cli-probe-') as temporary:
  r=subprocess.run([codex,'debug','models','--help'],cwd=temporary,capture_output=True,text=True,timeout=20)
  report['debug_models_help']=dict(code=r.returncode,stdout=r.stdout,stderr=r.stderr)
  if r.returncode==0:
   r=subprocess.run([codex,'debug','models'],cwd=temporary,capture_output=True,text=True,timeout=60)
   try:
    data=json.loads(r.stdout); report['catalog']=data
   except ValueError: report['catalog_parse_failed']=True;report['raw_output_bytes']=len(r.stdout);report['stderr']=r.stderr[-3000:]
   report['catalog_exit_code']=r.returncode
 p=ROOT/'artifacts/reality/cli-model-catalog.json';p.parent.mkdir(parents=True,exist_ok=True);p.write_text(json.dumps(report,indent=2)+'\n')
 print('REALITY_BUNDLE_BEGIN');print(json.dumps({str(p.relative_to(ROOT)):base64.b64encode(p.read_bytes()).decode()}));print('REALITY_BUNDLE_END')
if __name__=='__main__':main()
