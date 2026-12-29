# proxy CPU 분류 기준 (`perf_split.csv`)

이 폴더에서 perf 항목으로 나눈 값은 `perf_split.csv` 하나다(REPORT 3.5 표). 그림 다섯 장은 perf를 쓰지 않는다. Fig. B(`fig_policy_cost_r500`)의 정책 비용도 perf가 아니라 cgroup CPU의 차이((host − 앱 container) 차이, `../scripts/ana/policy_cost.py`)다.

**코드** (모두 `../scripts/`에 있다):

| 파일 | 하는 일 | 원본 |
|---|---|---|
| `overhead/classify.py` | 점의 perf 샘플 하나하나를 항목 하나로 나누고 점마다 `buckets.json`을 쓴다 | `microservices-demo/mesh-bench/overhead/classify.py`와 바이트 단위로 같다. 마지막 수정이 2026-11-01이고 `buckets.json`은 2026-11-13 20:06–20:07에 만들어졌으므로, 이 판이 돌았다 |
| `ana/perf_split.py` | 구성 11개의 `buckets.json`에서 proxy 항목의 비율과 `outside_of_all`을 계산해 `perf_split.json`을 쓴다 | `mesh-bench/results/dsb-choibar-l30-20261113-noc6/perf/ana/perf_split.py`와 바이트 단위로 같다 |
| `overhead/run.py` (`measure()`) | perf 기록과 `perf script` 명령 | 측정 때 판의 사본이다. `mesh-bench/overhead/run.py`는 그 뒤 다른 측정을 위해 바뀌었지만, perf 명령 두 줄은 같다 |
| `overhead/run_mi.py` | 점 하나의 시간 창(perf 4.5 s) | 같은 사정이다. 시간 창 줄(`R.A0, … = 2.5, 10, 10, 4.5, 15, 4`)은 같다 |
| `dsb-choibar/run_dsb.py` | wrk2를 쓸 때 CPU 창을 wrk2의 calibration 뒤로 옮긴다(`R.A0`, `R.A1`) | 같은 사정이다. 그 두 줄은 `mesh-bench/dsb-choibar/run_dsb.py`와 같다 |

`perf_split.csv`는 `perf_split.json`을 열 그대로 옮긴 것이다(11줄 × 7열 모두 같은 값).

## 1. 무엇을 나누나

- **값은 비율이다.** proxy container의 perf cycles를 항목 여섯 개로 나눈다. 한 줄의 여섯 값을 더하면 1이다. core로 바꾸지 않았다(CPU 창의 core를 곱하지 않는다).
  - 항목의 값 = 그 항목 샘플의 cycles 합 ÷ proxy container 샘플의 cycles 합
- **`outside_of_all`**은 따로 계산한다. = 앱 container도 proxy container도 아닌 샘플의 cycles ÷ (proxy + 앱 + 그 샘플의 cycles).
- **점:** 구성 11개의 500 req/s 점이다(perf 단계, `mesh-bench/results/dsb-choibar-l30-20261113-noc6/perf/<구성>/rep1/r500`).
  - 구성: `L1-opaque`, `I1-l4`, `A1-l4`, `L2-l7`, `I2-l7`, `A2-l7`, `L2all-all`, `I2all-all`, `A2all-all`, `L2x50-regex50`, `I2x50-regex50`
  - Cilium 구성은 없다(`perf_split.py`의 `ROWS`에 없다).

## 2. 그룹: 샘플이 속한 cgroup으로 정한다

`perf script`가 샘플마다 cgroup 경로를 적는다. `classify.py`는 거기서 `cri-containerd-<id>.scope`를 찾고, 그 점의 `meta.json`(측정 때 기록한 container 목록)에서 그 container를 찾는다.

| 그룹 | 들어가는 것 (`meta.json`의 `role`) |
|---|---|
| proxy | `role`이 `sidecar`인 container: Linkerd와 Istio의 sidecar proxy(pod 30개), ztunnel, waypoint |
| 앱 | `role`이 `app`인 container 30개: hotelReservation 서비스(pod 19개), memcached 3개, MongoDB 6개, consul, jaeger |
| 그 밖 (`outside_of_all`) | 위 목록에 없는 cgroup의 샘플 모두: `system.slice`(containerd, kubelet), Kubernetes control plane과 그 밖의 pod, mesh agent(istio-cni), container 밖의 kernel thread와 idle CPU의 softirq |

- 샘플의 cgroup은 샘플이 찍힐 때 그 CPU에서 돌던 task의 cgroup이다. 그래서 proxy thread가 돌 때 처리된 softirq는 proxy의 kernel 샘플이 된다.

## 3. perf 기록

```
perf record -q -a -e cycles -F 499 --call-graph lbr --all-cgroups -o perf.data -- sleep 4.5
perf script -i perf.data --no-inline -F comm,pid,tid,cpu,time,period,ip,sym,dso,cgroup | gzip -1 > perf.txt.gz
```

- **언제:** wrk2 한 번 안에서 CPU 창 바로 뒤의 4.5 s, 같은 부하다.
  - wrk2는 처음 10 s(+ thread당 연결 수 × 1 ms)를 calibration으로 쓴다. CPU 창은 calibration이 끝나고 0.5 s 뒤부터 7.5 s다. perf 단계는 250, 500 req/s를 쟀으므로 calibration은 10.02 s, CPU 창은 시작 후 10.52–18.02 s다.
  - perf의 시작 시각(`B0` = 10 s)은 CPU 창이 끝날 때 이미 지났으므로, perf는 CPU 창이 끝나자마자 시작해 4.5 s 돈다(약 18.0–22.5 s). wrk2가 지연을 기록하는 구간 안이다. perf 단계의 점(`points.csv`의 `src` `perf`)은 어느 그림에도 쓰지 않는다.
- **`perf script`:** 점이 끝난 바로 뒤, container와 그 binary가 아직 있을 때 `nice -n 10`으로 돌렸다.
- **샘플의 무게:** 샘플마다의 `period`(cycles)를 더한다. 샘플 수가 아니다.
- **call chain:** LBR로 기록했다. 하드웨어가 기록하는 깊이까지만 있다.

## 4. 샘플 하나를 항목으로

### 4.1 kernel인가 user인가

샘플의 맨 앞 frame(leaf)이 kernel(`dso`가 `[kernel`로 시작)이면 그 샘플은 **kernel**이다.
- 그 프로세스의 kernel 시간이 모두 들어 있다: TCP/IP, loopback·veth, netfilter, softirq, scheduler, epoll·futex, syscall 진입, 메모리(page fault), 복사.
- `classify.py`는 kernel 샘플을 다시 나눈 `sidecar_ksub`도 쓰지만 `perf_split.csv`에는 쓰지 않았다.

### 4.2 proxy의 user 샘플

**규칙 고르기:**
- 점의 `meta.json`의 `mesh`가 `istio`(Istio sidecar)이거나 container의 `kind`가 `waypoint`, `cilium-envoy`이면 Envoy 규칙(표 B)을 쓴다.
- 나머지는 Rust 규칙(표 A)을 쓴다: Linkerd sidecar(`mesh` `l5d`)와 ztunnel(Istio ambient 점의 `mesh`는 `ambient`).

**결정 순서:** leaf에서 call chain을 따라 위로 올라가며 frame마다 아래 순서로 본다. 처음 정해지는 곳에서 멈춘다.

1. kernel frame이면 건너뛴다.
2. 이름이 `[unknown]`, 빈 이름, `_`이면 건너뛴다.
3. telemetry 우선 규칙(`linkerd_io::sensor`, `linkerd_transport_metrics`)에 맞으면 **telemetry**다.
4. 공통 frame이면 건너뛴다. 그 비용은 부른 쪽 frame의 항목으로 간다.
5. (Rust 규칙만) `tracing_core`, `tracing_subscriber`, `tracing_log`, `tracing::`이면 여기서 정한다. 그 위 call chain에 `linkerd_tracing`, `linkerd_opentelemetry`, `opentelemetry*`, `tracing_opentelemetry`, `linkerd_trace_context`, `linkerd_http_access_log`가 있으면 **telemetry**, 없으면 **runtime**(`other`)이다.
6. 항목 규칙을 `mtls`, `telemetry`, `l7_policy`, `l7_parsing`, `other` 순서로 맞춰 보고, 처음 맞는 항목이다.
7. 어느 규칙에도 맞지 않는 frame은 건너뛰고 위 frame으로 간다.
8. 끝까지 정해지지 않으면 **runtime**(`other`)이다.

**이름 맞추는 법 (`head()`):**
- 함수 이름에서 `+0x…`, `virtual thunk to ` 같은 앞말, C++ 인자 목록, generic 인자(`<…>`)를 뗀다.
- `<A as B>::f`는 A만 남긴다. 옛 Rust mangling(`_ZN…`)은 경로의 앞 세 부분으로 푼다.
- 남은 이름의 **앞부분**이 규칙과 맞는지 본다(정규식 `^(…)`). 아래 표에서 "단어 끝까지"라고 쓴 묶음은 이름 바로 뒤가 `::` 같은 단어 경계여야 맞는다. 나머지는 앞부분만 같으면 맞는다.

**표 A. Rust 규칙 (Linkerd sidecar, ztunnel)**

| 항목 (`perf_split.csv` 열) | 이름의 앞부분 |
|---|---|
| mTLS (`mtls`) | 단어 끝까지: `rustls`, `aws_lc_rs`, `aws_lc_sys`, `aws_lc_*`, `tokio_rustls`, `linkerd_meshtls*`, `linkerd_tls`, `linkerd_rustls`, `rustls_webpki`, `webpki`, `x509_parser`, `ring`. 앞부분만: `aws_lc_0_`, `aes_`, `_aes_`, `aesni_`, `gcm_`, `ghash`, `x25519`, `ec_`, `ecp_`, `bn_`, `BN_`, `sha256_`, `sha512_`, `EVP_`, `CRYPTO_` |
| telemetry (`telemetry`) | `prometheus_client`, `linkerd_metrics`, `linkerd_http_metrics`, `linkerd_http_prom`, `linkerd_transport_metrics`, `linkerd_stack_metrics`, `linkerd_app_inbound::metrics`, `linkerd_app_outbound::metrics`, `linkerd_app_core::metrics`, `linkerd_tracing`, `linkerd_trace_context`, `linkerd_opentelemetry`, `opentelemetry*`, `tracing_opentelemetry`, `linkerd_http_access_log`, `linkerd_proxy_tap` |
| policy (`l7_policy`) | `linkerd_app_inbound::policy`, `linkerd_proxy_server_policy`, `linkerd_server_policy`, `linkerd_http_route`, `linkerd_router`, `linkerd_app_outbound::http::{logical,concrete,retry,breaker,require_id_header}`, `linkerd_distribute`, `linkerd_proxy_balance*`, `linkerd_pool*`, `linkerd_proxy_client_policy`, `linkerd_http_retry`, `linkerd_retry`, `linkerd_http_stream_timeouts`, `linkerd_http_classify`, `linkerd_app_core::classify`, `linkerd_app_inbound::http::router`, `governor`, `linkerd_load_biaser`, `linkerd_ewma`, `hyper_balance`, `tower::balance`, `tower::load`, `tower::ready_cache` |
| L7 parsing (`l7_parsing`) | 단어 끝까지: `h2`, `hyper`, `hyper_util`, `httparse`, `http`, `http_body*`, `linkerd_http_detect`, `linkerd_detect`, `linkerd_proxy_http`, `linkerd_http_{box,body_eos,upgrade,insert,retain,override_authority,variant}`, `linkerd_app_inbound::http`, `linkerd_app_outbound::http`, `linkerd_app_core::errors`, `linkerd_error_respond` |
| runtime (`other`) | 단어 끝까지: `tonic`, `prost`, `linkerd_proxy_identity_client`, `linkerd_tonic*`, `linkerd_service_profiles`, `linkerd_proxy_api_resolve`, `linkerd_app_core::control`, `hickory*`, `linkerd_dns`, `linkerd_app_admin`, `tokio`, `mio`, `tower`, 위에 없는 `linkerd_*`, `linkerd2_proxy` |
| 공통 (건너뜀) | 단어 끝까지: `*@plt`, `bcmp`, `core`, `alloc`, `std`, `bytes`, `hashbrown`, `indexmap`, `smallvec`, `parking_lot*`, `lock_api`, `crossbeam*`, `futures*`, `pin_project*`, `slab`, `either`, `arc_swap`, `once_cell`, `tokio::sync`, `tokio::io`, `tokio_util`, `tower::util`, `tower_service`, `tower_layer`, `linkerd_stack`, `linkerd_stack_tracing`, `linkerd_io`, `tracing::instrument`, jemalloc(`tikv_jemalloc*`, `_rjem*`, `je_*`), `memcpy`·`memmove`·`memset`·`memcmp`(와 `__` 붙은 것), `malloc`·`free`·`realloc`·`calloc`·`cfree`, `_int_*`, `__libc_*`, `__vdso*`, `clock_gettime*`, `_ZN4core`, `_ZN5alloc`, `_ZN3std` |

**표 B. Envoy 규칙 (Istio sidecar, waypoint)** (모두 앞부분만 맞춘다)

| 항목 (`perf_split.csv` 열) | 이름의 앞부분 |
|---|---|
| mTLS (`mtls`) | `bssl::`, `SSL_`, `ssl_`, `tls13_`, `tls_`, `aes_`, `aesni_`, `gcm_`, `ghash`, `ecp_nistz`, `fiat_`, `x25519`, `X25519`, `rsaz_`, `bn_`, `BN_`, `EVP_`, `CRYPTO_`, `sha256_block`, `sha512_block`, `chacha`, `ChaCha`, `poly1305`, `ec_`, `EC_`, `RSA_`, `rsa_`, `x509`, `X509`, `Envoy::Extensions::TransportSockets::Tls`, `Envoy::Ssl::`, `Envoy::Tls::` |
| telemetry (`telemetry`) | `Envoy::Stats::`, Istio stats filter(`Envoy::Extensions::HttpFilters::IstioStats`, `Envoy::Extensions::Filters::Http::IstioStats`, `Envoy::Extensions::<하나>::IstioStats`), `Envoy::Extensions::HttpFilters::GrpcStats`, `Envoy::Grpc::ContextImpl`, `Envoy::Grpc::FrameInspector`, `Envoy::Tracing::`, `Envoy::Extensions::Tracers`, `opentelemetry`, `Envoy::AccessLog`, `Envoy::Extensions::AccessLoggers`, `Envoy::Formatter`, PeerMetadata filter(`Envoy::Extensions::HttpFilters::PeerMetadata`, `Envoy::Extensions::<하나>::PeerMetadata`), `Istio::`, `Envoy::Extensions::Filters::Common::Expr`, `Envoy::Extensions::RequestId`, `Envoy::Tcp::MetadataExchange`, `Envoy::Extensions::<하나>::MetadataExchange`, `hist_` |
| policy (`l7_policy`) | `Envoy::Router::`, `Envoy::Upstream::`, `Envoy::ConnectionPool`, `Envoy::Http::MultiplexedActiveClient`, `Envoy::Http::ConnPool`, `Envoy::Http::Http2::ConnPool`, `Envoy::Http::FixedHttpConnPool`, `Envoy::Extensions::LoadBalancingPolicies`, `Envoy::Extensions::HttpFilters::RBACFilter`, `Envoy::Extensions::Filters::Common::RBAC`, `Envoy::Extensions::HttpFilters::LocalRateLimit`, `Envoy::Extensions::Filters::Common::LocalRateLimit`, `Envoy::Extensions::HttpFilters::Fault`, `Envoy::Extensions::HttpFilters::Cors`, `Envoy::Http::Alpn`, `Envoy::Extensions::Retry` |
| L7 parsing (`l7_parsing`) | `nghttp2_`, `http2::`, `spdy::`, `llhttp`, `http_parser`, 위 policy 규칙에 맞지 않은 `Envoy::Http::` |
| runtime (`other`) | 나머지 `Envoy::`, libevent(`event_`, `evmap`, `epoll_dispatch`, `evutil`), `tcmalloc`, `TCMalloc` |
| 공통 (건너뜀) | `*@plt`, `bcmp`, `decltype`, `std::`, `absl::`, `google::protobuf`, `memcpy`·`memmove`·`memset`·`memcmp`(와 `__` 붙은 것), `tcmalloc::`, `TCMalloc`, `operator new`, `operator delete`, `malloc`, `free`, `realloc`, `calloc`, `_int_`, `__libc_`, `re2::`, `fmt::`, `spdlog::`, `Envoy::Buffer::`, `Envoy::Random::`, `__vdso`, `clock_gettime` |

### 4.3 앱의 샘플

`perf_split.csv`는 앱 샘플을 나누지 않는다. 앱 샘플의 cycles는 `outside_of_all`의 분모에만 들어간다. (`classify.py`는 앱 샘플도 kernel, `app_user`, `app_grpc`로 나눠 `buckets.json`에 적지만 이 파일에는 쓰지 않았다.)

## 5. 열과 항목의 대응

| `perf_split.csv` 열 | REPORT 3.5 표의 열 | `buckets.json`에서 |
|---|---|---|
| `kernel` | networking + kernel | `sidecar.kernel` ÷ `sidecar` 합 |
| `l7_parsing` | L7 parsing | `sidecar.l7_parsing` ÷ `sidecar` 합 |
| `other` | runtime | `sidecar.other` ÷ `sidecar` 합 |
| `l7_policy` | policy | `sidecar.l7_policy` ÷ `sidecar` 합 |
| `telemetry` | telemetry | `sidecar.telemetry` ÷ `sidecar` 합 |
| `mtls` | mTLS | `sidecar.mtls` ÷ `sidecar` 합 |
| `outside_of_all` | (표에 없음) | `unmatched_cycles` ÷ (`sidecar` 합 + `app` 합 + `unmatched_cycles`) |

- REPORT 3.5 표의 열 이름은 `measurement/policy-split`의 proxy 항목과 같다(같은 `classify.py`). 그 그림의 범례 이름으로는 networking + kernel = Mesh networking + kernel, L7 parsing = L7 protocol parsing, runtime = Proxy runtime, policy = Policy enforcement, telemetry = Telemetry다.
- `buckets.json`의 `sidecar`는 proxy 그룹 전체다(sidecar만이 아니다). ambient L7 줄은 waypoint와 ztunnel의 cycles를 합쳐 나눈 비율이다.
- **줄:** `L1-opaque` Linkerd L4, `I1-l4` Istio sidecar L4, `A1-l4` Istio ambient L4(ztunnel), `L2-l7` Linkerd L7, `I2-l7` Istio sidecar L7, `A2-l7` Istio ambient L7(waypoint + ztunnel), `*2all-all` 정책 모두, `*2x50-regex50` route regex 50개. L7 줄은 L7 경로만(그림의 L7 proxy path only), L4 줄은 L4 경로만 켠 구성이다.
- REPORT 3.5 표의 %는 이 값 × 100을 반올림한 것이고, 0은 `–`로 적었다. 표에 없는 줄(Istio sidecar L4, 정책 모두, regex 50개)도 이 파일에 있다.

## 6. 알려진 한계

**규칙에서 오는 것 (크기는 재지 않았다):**
- **runtime(`other`)에는 나눌 수 없던 샘플도 들어 있다.** LBR이 기록한 깊이 안에서 규칙에 맞는 frame을 찾지 못한 샘플, 이름 없는 frame뿐인 샘플이다.
- **ztunnel 자신의 module(`ztunnel::*`)은 어느 규칙에도 없다.** 건너뛰고 부른 쪽으로 올라가므로, 대개 `tokio` frame에서 runtime이 된다. ztunnel 안의 인가 같은 일도 그렇다. ztunnel의 `h2`, `hyper`, `http` frame은 L7 parsing이 된다. Istio ambient L4(`A1-l4`, ztunnel만)의 L7 parsing 값은 이 frame들이다.
- **`linkerd_tls::server::ServerTls::labels`가 mTLS로 들어간다.** TLS 상태를 metrics label로 만드는 함수인데 `linkerd_tls` crate 안에 있다. (`measurement/policy-split/raw/CLASSIFICATION.md`가 같은 규칙에서 적은 한계다.)
- **Envoy의 regex(`re2::`)는 공통 frame이라 부른 쪽으로 간다.** route 매칭이 부르면 `Envoy::Router::`로 policy가 된다.
- **Envoy의 `Envoy::Http::` 가운데 policy 목록에 없는 것은 모두 L7 parsing이다.** HTTP connection manager와 filter chain을 도는 코드도 여기에 든다.
- **표 B와 표 A의 일부 묶음은 앞부분만 맞춘다.** `free`, `ec_`, `ssl_` 같은 앞부분은 다른 함수 이름도 잡을 수 있다.

**측정에서 오는 것:**
- 비율은 CPU 창이 아니라 그 뒤 4.5 s의 perf 기록에서 나온다.
- Cilium은 이 표에 없다. cilium-envoy는 배포된 binary에 symbol이 없다(REPORT 3.3.1).
- hotelReservation의 Go binary에는 symbol table이 없지만, 앱 샘플은 이름으로 나누지 않으므로(4.3) 이 표에는 영향이 없다.
