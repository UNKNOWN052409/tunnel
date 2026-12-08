"""Focused cluster checks with raw output, node identity and source hashes."""
import base64,hashlib,json,os,socket,sys,time
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'tools/audit'))
from common import go_env,run

def main():
 mode=sys.argv[1] if len(sys.argv)>1 else 'transport'
 go,env=go_env()
 tests=['./pkg/runtime/transport','./pkg/runtime/tunnel']
 if mode=='red':cmd=[go,'test','-count=1','-timeout=30s','-run','TestRequiredCapabilities|TestSelectionPriority|TestAuthenticationFailsClosed|TestClientRejectsOversized|TestMuxLargeWriteIntegrity|TestChannelReadDeadline|TestPeerLoss',*tests]
 elif mode=='lab':cmd=[go,'test','-race','-count=1','-timeout=180s','./internal/realitylab','./cmd/fabric-lab']
 elif mode=='api':cmd=[go,'test','-race','-count=1','-timeout=90s','./pkg/runtime/api']
 elif mode=='all':cmd=[go,'test','-race','-count=1','-timeout=180s','./...']
 else:cmd=[go,'test','-race','-count=1','-timeout=90s','./pkg/runtime/transport/...','./pkg/runtime/tunnel']
 result={'mode':mode,'hostname':socket.gethostname(),'started_at':time.time(),'command':cmd,'source_receipt':{str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'pkg/runtime').rglob('*.go'))},'result':run(cmd,env=env,timeout=360)}
 out=ROOT/'artifacts/reality'/('check-'+mode+'.json');out.parent.mkdir(parents=True,exist_ok=True);out.write_text(json.dumps(result,indent=2)+'\n')
 print('REALITY_BUNDLE_BEGIN');print(json.dumps({str(out.relative_to(ROOT)):base64.b64encode(out.read_bytes()).decode()}));print('REALITY_BUNDLE_END');print(json.dumps({'code':result['result']['code'],'seconds':result['result']['seconds'],'node':result['hostname']}))
 sys.exit(result['result']['code'])
if __name__=='__main__':main()
