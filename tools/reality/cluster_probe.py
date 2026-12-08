"""Inspect dispatch control files on the authorized head; never output credential values."""
import base64,hashlib,json,os,re,shutil,socket,subprocess
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
files=[]
for p in [Path('/usr/local/bin/ms-offload'),Path('/root/.local/bin/msc'),Path('/root/.local/bin/mscompute'),Path('/usr/local/bin/mscompute')]:
 if not p.exists():continue
 text=p.read_text(errors='replace')
 redacted=[]
 for line in text.splitlines():
  if re.search(r'(?i)(token|password|secret|api.?key|session.?id|authorization|cookie)',line):
   redacted.append('[credential-related line omitted]')
  else:redacted.append(line)
 files.append({'path':str(p),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest(),'text':'\n'.join(redacted)})
dirs={}
for p in ['/root/.config/mscompute','/root/.mscompute','/opt/mscompute','/root/mscompute','/etc/mscompute','/root/.local/bin']:
 try:dirs[p]=[str(x.name) for x in Path(p).iterdir()]
 except OSError:pass
rs_sources={str(p):p.read_text(errors='replace') for p in Path('/root/mscompute/rust-scheduler').rglob('*.rs') if 'target' not in p.parts}
studios_path=Path('/root/mscompute/gradio-terminal/studios.json')
try:
 config=json.loads(studios_path.read_text()); studios=[{k:v for k,v in item.items() if k in {'name','ts_host','cpus','memory','port','user','project','cores','state'}} for item in config.get('studios',[])]
except (OSError,ValueError):studios=[]
result={'hostname':socket.gethostname(),'files':files,'directories':dirs,'scheduler_sources':rs_sources,'authorized_studios':studios}
out=ROOT/'artifacts/reality/cluster-control.json';out.parent.mkdir(parents=True,exist_ok=True);out.write_text(json.dumps(result,indent=2)+'\n')
print('REALITY_BUNDLE_BEGIN');print(json.dumps({'artifacts/reality/cluster-control.json':base64.b64encode(out.read_bytes()).decode()}));print('REALITY_BUNDLE_END')
