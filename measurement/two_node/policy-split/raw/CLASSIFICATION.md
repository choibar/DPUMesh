# host CPU 분류 기준

이 폴더의 `split_*.csv`와 `fig_policy_split_*.csv`에 있는 항목이 어떻게 정해졌는지 적었다. 노드 하나 측정(`measurement/policy-split`)과 같은 규칙이고, 두 노드에서 더한 것은 7절에 있다.

**코드** (모두 `../scripts/`):

| 파일 | 하는 일 |
|---|---|
| `pcost_split_2n.py` | 서버마다의 분해와 두 서버 합 |
| `pcost_split.py` | 서버 하나의 분해 |
| `classify.py` | proxy 규칙과 kernel/user 구분 |
| `hostdp.py` | management |
| `gosym.py` | Go 함수 이름 |

## 1. 두 단계로 나눈다

1. **그룹의 core:** 점마다 CPU 창(profiler 없음; OB 2.5–10 s, DSB 10.6–18.1 s) 동안 서버마다, 그룹마다 CPU를 쟀다(cgroup 사용량, 2절).
2. **그룹 안의 비율:** CPU 창 바로 뒤에 같은 부하로 뜬 perf 기록에서, 그룹마다 cycles를 항목별로 나눈 비율을 구했다(4절).

**항목의 core = 그룹의 core × 그 그룹 perf cycles 중 그 항목의 비율**

- **막대 높이(host CPU)는 perf와 상관없는 값이다.** CPU 창의 `/proc/stat` busy core에서 로그인 세션(`user.slice`)을 뺀 값이다.
- **perf는 그룹 안을 나누는 데만 쓴다.** 그래서 perf가 CPU를 조금 더 많이 또는 적게 세더라도 항목들의 합은 그룹의 core와 같다.

## 2. 그룹: 샘플이 속한 cgroup으로 정한다

| 그룹 | 들어가는 것 | core |
|---|---|---|
| 앱 container | 앱 pod의 container. OB의 redis, DSB의 DB와 memcached를 포함한다 | 그 cgroup들의 사용량 합 |
| mesh proxy | sidecar container(linkerd-proxy, istio-proxy), ztunnel, waypoint, cilium-envoy | 그 cgroup들의 사용량 합 |
| management | `system.slice`(containerd와 shim, kubelet, 그 밖의 서비스)와, 앱도 proxy도 아닌 pod(Kubernetes control plane, coredns, kube-proxy, flannel, mesh agent) | `hostdp.py`. mesh agent(cilium-agent, istio-cni)는 `mesh_agents` 열로 따로 적는다 |
| kernel outside processes | host − management − 앱 − proxy. 어느 cgroup에도 잡히지 않은 kernel 일이다(idle CPU에서 돈 network softirq, ksoftirqd) | 뺄셈으로 구한다. perf로 나누지 않는다 |

## 3. perf 기록

`perf record -a -e cycles -F 499 --call-graph lbr --all-cgroups`

- **언제:** CPU 창이 끝나고 0.3 s 뒤부터 두 서버에서 같은 4.5 s 동안 기록했다(OB 10.3–14.8 s, DSB 18.4–22.9 s 구간).
- **cgroup:** 샘플마다 cgroup이 찍힌다. 점의 `meta.json`에 있는 container 목록으로 그룹을 정한다.
- **call chain:** LBR로 기록했다. 하드웨어가 기록하는 깊이까지만 있다.
- **검증:** perf가 잡은 각 그룹의 core(cycles ÷ 2.3 GHz ÷ 4.5 s)를 CPU 창의 core와 비교했다. 비율은 서버별로 앱 0.83–1.00, proxy 0.88–1.09다(`split_*.csv`의 `perf_app_cores`, `perf_proxy_cores`). turbo를 끄고 2.3 GHz로 고정했기 때문에 cycles를 시간으로 바꿀 수 있다.

## 4. 샘플 하나를 항목으로

### 4.1 kernel인가 user인가

샘플이 찍힌 함수(leaf)가 kernel이면 그 샘플은 kernel이다.
- 앱의 kernel 샘플 → Host kernel (networking)
- proxy의 kernel 샘플 → Mesh networking + kernel

이 두 kernel 항목에는 TCP/IP만 있는 게 아니다. 그 프로세스의 kernel 시간이 모두 들어 있다(syscall, scheduler, epoll·futex, 메모리, netfilter, loopback·veth).

### 4.2 proxy의 user 샘플

**적용하는 규칙:**
- Linkerd sidecar와 ztunnel에는 Rust 규칙(표 A)을 쓴다. ztunnel은 Rust로 짠 proxy다.
- Istio sidecar, waypoint, cilium-envoy에는 Envoy 규칙(표 B)을 쓴다.

**결정 순서:** leaf에서 call chain을 따라 위로 올라가며 frame마다 아래 순서로 본다. 처음 정해지는 곳에서 멈춘다.

1. telemetry 우선 규칙(`linkerd_io::sensor`, `linkerd_transport_metrics`)에 맞으면 Telemetry다.
2. 공통 frame이면 건너뛴다. 그 비용은 부른 쪽 frame의 항목으로 간다.
3. Rust의 `tracing` 기계(`tracing_core`, `tracing_subscriber`, `tracing_log`, `tracing::`)는 그 위 call chain에 tracing exporter, trace context, access log(`linkerd_tracing`, `linkerd_opentelemetry`, `opentelemetry*`, `linkerd_trace_context`, `linkerd_http_access_log`)가 있으면 Telemetry, 없으면 Proxy runtime이다.
4. 항목 규칙(표 A 또는 B)에 맞으면 그 항목이다.
5. 끝까지 맞는 frame이 없으면 Proxy runtime이다.

**이름 맞추는 법:** 함수 이름에서 generic 인자, trait impl(`<A as B>`의 A만 남김), C++ 인자 목록을 떼고, 남은 module 경로의 **앞부분**이 규칙과 맞는지 본다.

**표 A. Rust 규칙 (Linkerd, ztunnel)**

| 항목 | 이름의 앞부분 |
|---|---|
| mTLS | `rustls`, `aws_lc_*`, `tokio_rustls`, `linkerd_meshtls*`, `linkerd_tls`, `linkerd_rustls`, `rustls_webpki`, `webpki`, `x509_parser`, `ring`; 암호 함수 `aes_`, `aesni_`, `gcm_`, `ghash`, `x25519`, `ec_`, `ecp_`, `bn_`, `BN_`, `sha256_`, `sha512_`, `EVP_`, `CRYPTO_` |
| Telemetry | `prometheus_client`, `linkerd_metrics`, `linkerd_http_metrics`, `linkerd_http_prom`, `linkerd_transport_metrics`, `linkerd_stack_metrics`, `linkerd_app_{inbound,outbound,core}::metrics`, `linkerd_tracing`, `linkerd_trace_context`, `linkerd_opentelemetry`, `opentelemetry*`, `tracing_opentelemetry`, `linkerd_http_access_log`, `linkerd_proxy_tap` |
| Policy enforcement | `linkerd_app_inbound::policy`, `linkerd_proxy_server_policy`, `linkerd_server_policy`, `linkerd_http_route`, `linkerd_router`, `linkerd_app_outbound::http::{logical,concrete,retry,breaker,require_id_header}`, `linkerd_distribute`, `linkerd_proxy_balance*`, `linkerd_pool*`, `linkerd_proxy_client_policy`, `linkerd_http_retry`, `linkerd_retry`, `linkerd_http_stream_timeouts`, `linkerd_http_classify`, `linkerd_app_core::classify`, `linkerd_app_inbound::http::router`, `governor`, `linkerd_load_biaser`, `linkerd_ewma`, `hyper_balance`, `tower::balance`, `tower::load`, `tower::ready_cache` |
| L7 protocol parsing | `h2`, `hyper`, `hyper_util`, `httparse`, `http`, `http_body*`, `linkerd_http_detect`, `linkerd_detect`, `linkerd_proxy_http`, `linkerd_http_{box,body_eos,upgrade,insert,retain,override_authority,variant}`, `linkerd_app_inbound::http`, `linkerd_app_outbound::http`, `linkerd_app_core::errors`, `linkerd_error_respond` |
| Proxy runtime | 위에 맞지 않는 나머지. `tokio`, `mio`, `tower`, `tonic`, `prost`, 위에 없는 `linkerd_*`(control plane client, DNS, admin 포함), ztunnel 자신의 module(`ztunnel::*`), 끝까지 맞는 frame이 없는 샘플 |
| 공통 (건너뜀) | `core`, `alloc`, `std`, `bytes`, `hashbrown`, `indexmap`, `smallvec`, `parking_lot*`, `lock_api`, `crossbeam*`, `futures*`, `pin_project*`, `slab`, `either`, `arc_swap`, `once_cell`, `tokio::sync`, `tokio::io`, `tokio_util`, `tower::util`, `tower_service`, `tower_layer`, `linkerd_stack`, `linkerd_stack_tracing`, `linkerd_io`, `tracing::instrument`, jemalloc, `memcpy`·`memmove`·`memset`·`memcmp`, `malloc`·`free`·`realloc`·`calloc`, `clock_gettime`, PLT stub |

**표 B. Envoy 규칙 (Istio sidecar, waypoint, cilium-envoy)**

| 항목 | 이름의 앞부분 |
|---|---|
| mTLS | `bssl::`, `SSL_`, `ssl_`, `tls13_`, `tls_`, `aes_`, `aesni_`, `gcm_`, `ghash`, `ecp_nistz`, `fiat_`, `x25519`, `rsaz_`, `bn_`, `EVP_`, `CRYPTO_`, `sha256_block`, `sha512_block`, `chacha`, `poly1305`, `ec_`, `RSA_`, `x509`, `Envoy::Extensions::TransportSockets::Tls`, `Envoy::Ssl::`, `Envoy::Tls::` |
| Telemetry | `Envoy::Stats::`, Istio stats filter, `GrpcStats`, `Envoy::Grpc::{ContextImpl,FrameInspector}`, `Envoy::Tracing::`, tracer extension, `opentelemetry`, `Envoy::AccessLog`, access logger extension, `Envoy::Formatter`, `PeerMetadata`, `Istio::`, `Filters::Common::Expr`, `RequestId`, `MetadataExchange`, `hist_` |
| Policy enforcement | `Envoy::Router::`, `Envoy::Upstream::`, `Envoy::ConnectionPool`, HTTP connection pool 계열, load balancing policy extension, RBAC filter, local rate limit, fault, CORS, `Envoy::Http::Alpn`, retry extension |
| L7 protocol parsing | `nghttp2_`, `http2::`, `spdy::`, `llhttp`, `http_parser`, 위 정책 규칙에 맞지 않은 `Envoy::Http::` |
| Proxy runtime | 나머지 `Envoy::`, libevent(`event_`, `evmap`, `epoll_dispatch`, `evutil`), tcmalloc, 끝까지 맞는 frame이 없는 샘플 |
| 공통 (건너뜀) | `std::`, `absl::`, `google::protobuf`, `memcpy`류, `tcmalloc::`, `operator new`·`operator delete`, `malloc`류, `re2::`, `fmt::`, `spdlog::`, `Envoy::Buffer::`, `Envoy::Random::`, `clock_gettime`, PLT stub |

**cilium-envoy:** 배포된 binary에 symbol이 없어 user frame 이름이 모두 `[unknown]`이다. 그래서 user 시간 전체를 "Proxy, not split"으로 둔다. kernel 시간은 4.1절대로 나뉜다.

### 4.3 앱의 user 샘플: RPC library인가 Host application인가

leaf에서 위로 올라가며, 공통 frame을 건너뛰고 처음 만나는 frame 하나가 정한다.
- 그 frame이 gRPC·HTTP/2·protobuf이면 → **RPC library**. 해당하는 이름은 `google.golang.org/grpc`, `golang.org/x/net/http2`, `google.golang.org/protobuf`, `github.com/golang/protobuf`, `grpc_core::`, `grpc_chttp2`, `grpc_`, `hpack`, `tsi_`, 생성된 protobuf 코드(`.pb.`, `/pb.`, `/proto.`)이고, gRPC C core 라이브러리(`libgrpc`, `cygrpc`, `grpcio`)도 포함한다.
- 그 밖이면 → **Host application**. 서비스 자신의 코드, interpreter, symbol 없는 JIT 코드가 여기에 든다.
- **공통 frame:** Go의 `runtime.`, `internal/`, `sync`, `syscall.`, `reflect.`, `strconv.`, `bytes.`, `strings.`, `unicode`, `math`, `sort.`, `errors.`, `context.`, `time.`, `io.`, `bufio.`, `os.`, `net.`, `golang.org/x/sys`, `memcpy`류, `malloc`·`free`, 그리고 libc·ld·libpthread·libstdc++·libm·libgcc·jemalloc·tcmalloc 안의 frame이다.
- **"첫 frame" 규칙을 쓰는 이유:** gRPC 서버에서는 handler 전체가 `grpc.(*Server).processUnaryRPC` 아래에서 돈다. 그래서 "call chain 어딘가에 gRPC가 있으면 RPC"로 세면 앱 코드 전체가 RPC가 된다.
- **DSB의 Go binary:** symbol table이 없다. 분류 전에 binary 안의 함수 표(`.gopclntab`)로 주소를 이름으로 바꿨다(`gosym.py`). 측정한 Go frame은 모두 이름을 얻었다(`go_frames_named`).

## 5. 열과 항목의 대응

| `split_*.csv` 열 | 그림의 항목 |
|---|---|
| `host_app` | Host application |
| `rpc` | RPC library |
| `host_kernel` | Host kernel (networking) |
| `mesh_kernel` | Mesh networking + kernel |
| `l7_parsing` | L7 protocol parsing |
| `policy` | Policy enforcement |
| `telemetry` | Telemetry (metrics, tracing, access log) |
| `mtls` | mTLS |
| `proxy_runtime` | Proxy runtime |
| `proxy_nosym` | Proxy, not split (binary without symbols) |
| `kernel_nocg` | Kernel outside processes |
| `mesh_agents` + `mgmt_other` | Management |

## 6. 알려진 한계

**크기를 잰 것:**
- **`linkerd_tls::server::ServerTls::labels`가 mTLS로 분류된다.** 이 함수는 TLS 상태를 metrics label로 만드는 함수인데, `linkerd_tls` crate 안에 있어서 이름 규칙으로는 mTLS로 들어간다. DPU perf(OB 500 req/s, Optimized proxy와 Optimized transport (DPUMesh))에서는 busy 샘플의 0.1%였다. host perf에서는 재지 않았다.

**크기를 재지 않은 것:**
- **OB의 RPC library 몫은 실제보다 작다.** C#(cart), Node(currency, payment), Java(ad)의 gRPC는 JIT 코드라 이름이 없어 Host application에 들어간다.
- **ztunnel 자신의 module(`ztunnel::*`)은 Proxy runtime으로 간다.** 그 안에서 하는 인가 같은 일도 마찬가지다.
- **LBR call chain의 깊이 한계.** 기록된 깊이 안에서 규칙에 맞는 frame을 찾지 못한 proxy 샘플은 Proxy runtime으로, 앱 샘플은 Host application으로 간다.

## 7. 두 노드 측정에서 더한 것

- **서버마다 따로 나눈다.** backend 서버(jet2)와 frontend 서버(jet1)를 위 방식으로 각각 나누고, 두 값을 더한 것이 그림의 막대다. `split_*.csv`의 `server` 열이 `jet2`, `jet1`, `both`(합)다.
- **perf 분류에 쓰는 container:** 서버마다 role이 앱(`app`, `redis`)이나 proxy(`sidecar`)인 container만 쓴다. 두 노드 측정은 점마다 mesh agent(cilium-agent, istio-cni), mesh control plane, 다른 사용자의 pod도 기록하는데, 이것들을 분류에 넣으면 앱으로 세게 된다. 그래서 분류에서 빼고 management로 보낸다.
- **jet1의 Linkerd symbol:** jet1에는 Linkerd proxy의 debug symbol 파일이 없었다. jet2와 같은 파일(build id 8a215ca9)을 jet1의 perf symbol cache에 넣었고, 모든 Linkerd frame이 이름을 얻었다.
