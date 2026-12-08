import base64,json,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'tools/audit'))
from common import go_env,run
paths=sys.argv[1:] or ["pkg/runtime/tunnel/stream_properties_test.go","pkg/runtime/tunnel/identity_policy_test.go","pkg/runtime/tunnel/channel.go","pkg/runtime/tunnel/client.go","pkg/runtime/transport/lifecycle_properties_test.go","pkg/runtime/transport/registry.go","pkg/runtime/transport/registry_properties_test.go","pkg/runtime/transport/tls/tls.go","pkg/runtime/transport/tls/reality_test.go","pkg/runtime/transport/tcp/tcp.go","pkg/runtime/transport/tcp/reality_test.go","pkg/runtime/api/runtime.go","pkg/runtime/api/reality_test.go","internal/realitylab/cache.go","internal/realitylab/client.go","internal/realitylab/cpu_other.go","internal/realitylab/cpu_unix.go","internal/realitylab/dataset.go","internal/realitylab/measure.go","internal/realitylab/protocol.go","internal/realitylab/realitylab_test.go","internal/realitylab/run.go","internal/realitylab/security.go","internal/realitylab/server.go","cmd/fabric-lab/main.go","pkg/runtime/transport/http11/conn.go","pkg/runtime/transport/http11/connect.go","pkg/runtime/transport/http11/connect_test.go","pkg/runtime/transport/http11/conn_test.go","pkg/runtime/transport/http11/http11.go","pkg/runtime/transport/http11/http11_test.go"]
if len(paths)==1 and paths[0].endswith('.json'):
    paths=json.loads((ROOT/paths[0]).read_text())
if not isinstance(paths,list) or not paths or any(not isinstance(p,str) or not p.endswith('.go') or Path(p).is_absolute() or '..' in Path(p).parts for p in paths):
    raise ValueError('expected explicit relative Go file paths')
go,env=go_env();result=run([str(Path(go).with_name('gofmt')),'-w',*paths],env=env)
print('REALITY_SOURCE_BEGIN');print(json.dumps({p:base64.b64encode((ROOT/p).read_bytes()).decode() for p in paths}));print('REALITY_SOURCE_END');print(json.dumps(result));sys.exit(result['code'])
