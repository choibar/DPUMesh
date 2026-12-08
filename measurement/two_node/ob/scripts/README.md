# scripts: 두 노드 OB 측정에 쓴 스크립트

## 현재 sweep의 공통 계정 설정

Linkerd/DPUMesh sweep의 계정 설정은 [`dpumesh/accounts.json`](dpumesh/accounts.json)에 모았다.

| 설정 | 용도 |
|---|---|
| `controller_user` | rapids4 로컬 kubectl/k6/helper 실행 계정 |
| `loadgen_home` | kubeconfig, k6 및 DPUMesh 부하 생성 작업 디렉터리의 기준 경로 |
| `app_user`, `app_uid`, `app_gid` | 앱 프로세스 계정 및 Pod 내부 실행/검증 UID/GID |
| `app_home` | 앱 소스·런타임·HOME 및 읽기 전용 마운트 기준 경로 |
| `host_ssh_user`, `dpu_ssh_user` | 기본 SSH adapter의 접속 계정 |
| `dpu_runtime_home` | 회차별 DPU runtime 디렉터리의 기준 경로 |

기본값은 기존 실행과 같다. `jihoon`으로 전환할 때는 `controller_user`, `app_user`와
실제 노드의 `jihoon` UID/GID를 설정한다. 앱 UID/GID는 실험 Host들에서 동일해야 하며,
Pod 검증은 UID/GID뿐 아니라 해당 UID의 계정명이 `app_user`와 일치하는지도 확인한다.
홈 경로는 계정명과 독립적이므로 기존 바이너리를 그대로 사용할 수도 있으나,
설정한 실행 계정에 필요한 파일 접근 권한이 있어야 한다. 계정/파일 생성이나 소유권 변경은 자동 수행하지 않는다.
root launcher 및 DPU systemd service의 관리 권한은 이 설정으로 변경하지 않는다.

설정은 결과 디렉터리와 loadgen helper에 `accounts.json`으로 복사한다.
다른 설정 파일을 사용하려면 실행 전에 `DMESH_OB_ACCOUNTS=/absolute/path/accounts.json`을 지정한다.
이 통합은 현재 `run_linkerd_sweep.py`, `run_dpumesh_sweep.py`, `k8sob/gen.py` 경로에 적용하며,
과거 측정 보관용 `launch/`, `overhead/` 스크립트는 변경하지 않는다.

## 현재 YAML 기반 Linkerd L7 baseline

`run_linkerd_sweep.py`는 [../config_inter.yaml](../config_inter.yaml)의 replica/배치를 그대로 사용한다.
기본값은 각 Pod의 Linkerd worker 1개, 양쪽 Host SMT/turbo off 및 2.3GHz다.
원래 `boutique.js` mix로 100/250/500/1000/2000/3000/4000/5000 RPS를 각 5초 warmup +
30초 측정한다. HTTP 실패율이 5% 이상이거나, 스윕 중 p50 500ms와 p99 1000ms 기준에 모두
도달하면 상위 부하를 중단한다. `--stop-fail-pct`로 실패율 기준을 바꿀 수 있다.
drop, 재시작과 성공 처리량은 측정 결과에 기록한다. k6 실행 실패 시 스윕을 중단한다.

```sh
python3 measurement/two_node/ob/scripts/run_linkerd_sweep.py \
  --config measurement/two_node/ob/config_inter.yaml \
  --output bench-results/ob-linkerd-NEW-RUN \
  --access-module /path/to/private/access.py --run
python3 measurement/two_node/ob/scripts/analyze_linkerd_sweep.py bench-results/ob-linkerd-NEW-RUN
```

`--run`을 생략하면 로컬 manifest/plan만 생성한다. Python의 PyYAML이 필요하며,
분석에는 `prometheus_client`가 필요하다. 두 sweep의 실험 리소스는 기존 `jihoon` namespace에 생성한다.
Linkerd control plane은 이미 정상 동작해야 하며, 앱 gRPC는 HTTP/2로 감지하고 mesh 간 자동 mTLS를 사용한다.
추가 authorization/retry/rate-limit 정책은 설정하지 않는다. 실제 TLS 여부는 raw metric에 기록한다.
CPU 제한은 두지 않으며, proxy worker 수는 주입된 Pod에서 재검증한다.

각 지점의 `snap-jet1.json`, `snap-jet2.json`에는 앱/프록시 cgroup CPU, 스레드 CPU,
앱 run queue 대기 및 Linkerd Prometheus 지표의 시작/끝 snapshot이 들어간다.
`snap-loadgen.json`에는 부하 생성기 CPU를 기록한다. 분석기는 시작 전 누적값과 관리 포트 요청을 제외하고
`throughput.csv`, `service-cpu-latency.csv`, `service-metrics.json`을 생성한다.
Linkerd histogram p99는 bucket 보간 추정치이며, k6 p99와 측정 위치가 다르다.
CPU/Linkerd 지표는 main의 30초 벽시계 구간, k6 summary는 gracefulStop 동안 완료된 main 요청도 포함한다.

`--frontend-proxy-workers 2`는 frontend 프록시만 바꾸는 병목 진단용 옵션이다.
이 결과는 기본 worker 1개 baseline과 별도 output에 저장한다. 모든 서비스의 replica/배치는 YAML에 유지된다.
Pod, Service, DPUMesh ResourceClaimTemplate에 실행별 `bench.dpumesh.io/ob-run` 라벨을
붙인다. 같은 이름의 리소스가 있으면 생성에 실패한다. 종료 시 그 실행의 라벨이 붙은
리소스와 임시 파일을 정리하고 CPU 설정을 복구한다. 두 runner는 기존 namespace를
그대로 사용하며, 다른 namespace는 control plane 확인, Service 주소 충돌 검사,
CPU 통계 수집을 위해 조회한다. `cleanup.json`에 복구 여부를 기록한다.

`../raw`의 데이터와 `../fig`의 그림을 다시 만드는 데 필요한 스크립트의 사본이다. 폴더 이름은 원래 위치와 같다. 스크립트가 서로를 `../overhead/`, `../k8sob/` 같은 상대 경로로 부르기 때문이다.

| 폴더 | 원래 위치 | 내용 |
|---|---|---|
| `overhead/` | `microservices-demo/mesh-bench/overhead/` | 두 노드 측정(`run_2n.sh`, `run_2n.py`, `nodesnap.py`, `mk2n.py`, 노드·mesh·부하 생성기 설정), 노드 하나 측정과 같은 부분(`run.py`, `run_mi.py`, `mk.py`, k6 스크립트, mesh 값 파일), 분석·export |
| `overhead/run_2n-plans/` | 같은 곳 | 단계 계획: 사전 측정, 배치 후보, 본 측정, ambient 정책 모두 다시 재기 |
| `k8sob/` | `microservices-demo/mesh-bench/k8sob/` | OB 매니페스트 생성(`gen.py`, `mk.py`가 부른다) |
| `launch/` | 측정 세션의 작업 폴더 | 단계를 차례로 시작한 스크립트와 ssh·sudo helper |

그림 그리기는 `measurement/plot_figs_2n.py`다. 그림을 그리면서 그림마다 그린 값을 `../raw/fig_<그림>.csv`로 쓴다.

## 측정

결과 폴더는 `microservices-demo/mesh-bench/results/twonode-ob-20261113-noc6/`다.

| 순서 | 계획 | 결과 | 내용 |
|---|---|---|---|
| 1 | `run_2n.sh` 단계 `check` | `check/one` | 노드 하나 배치, no sidecar 500 req/s: rapids4에서 보낸 부하가 노드 하나 측정과 맞는지 |
| 2 | `ob-pilot-split.sh` | `pilot/split` | 26 pod로 L7 경로만 곡선 1,000 req/s 간격, ambient waypoint의 크기·위치 비교 |
| 3 | `ob-layout.sh` (`NAME`, `PODS`, `WPLS`) | `layout/k1`–`k4`, `s1`, `s2` | 배치 후보마다 no sidecar와 mesh마다 L7 경로만 곡선 |
| 4 | `ob-main.sh` | `part1`, `load`, `knee/r1`, `knee/r2` | 본 측정: 요청 하나씩과 100–1,000 req/s, 부하 곡선, 무릎 반복 두 번(`knee2n_plan.py`가 계획을 만든다) |
| 5 | `ob-redo-amball.sh` | `load/amb-hi`, `knee/r*/amb-hi` | ambient 정책 모두의 곡선과 무릎 반복. 4단계에서 waypoint를 기다리다 배포가 실패해 다시 쟀다 |
| 6 | `ob-amb6x4.sh`, `ob-amb6x4-redo.sh` | `load/amb-6x4`, `knee/r*/amb-6x4` | ambient 두 곡선을 waypoint 6 × 4로 3,500 req/s부터 세 번. `ob-amb6x4-redo.sh`는 rapids4의 확인 요청이 한 번 실패해 건너뛴 L7 경로만 한 번 |

- `launch/start2n-ob.sh`가 `run_2n.sh`의 사본을 떠서 환경변수와 함께 실행한다. 다른 `launch/` 스크립트는 앞 단계가 끝나기를 기다렸다 다음 단계를 시작한다.
- 결과 폴더의 `config/`에 각 실행의 `run_2n.sh`, 계획 파일, 값 파일 사본이 있고, `chain.log`에 단계마다 세 기계의 설정이 남아 있다.

## 측정값에서 그림까지

```
python3 overhead/export_2n.py ob <results>/twonode-ob-20261113-noc6 ../raw   # raw의 측정값과 그림의 입력
python3 ../../../plot_figs_2n.py ../raw ../fig                                  # 그림, raw/fig_<그림>.csv(그린 값)
python3 overhead/tables_2n.py <results>/twonode-ob-20261113-noc6 ../raw      # REPORT의 표
python3 overhead/cap2n.py <results>/twonode-ob-20261113-noc6/layout/k1       # 배치 후보의 막힘 표
```

## 주의

- **경로:** 스크립트 안의 경로는 원래 위치를 가리킨다. 다시 돌리려면 `launch/*.sh`의 `S`, `OV`, `R`와 `run_2n.sh`의 경로를 바꿔야 한다.
- **측정 때와 다른 곳:** `overhead/run_2n.sh`의 `check` 단계는 노드 하나 측정의 `raw/load_curve.csv`를 읽는다. 측정 때 돈 사본(결과 폴더의 `config/`)은 같은 파일을 그때 이름인 `fig_load.csv`로 읽었다. 나머지 harness 사본은 측정 때와 같다.
- **비밀번호:** jet1과 rapids4의 root 작업은 sudo 비밀번호 파일(`helpers/.pw`, 실행 중에만 있고 끝나면 지운다)로 한다. 사본의 `launch/`는 그 비밀번호를 환경변수 `SUDO_PW`로 받는다. 비밀번호는 넣지 않았다.
- **넣지 않은 것:** OB 소스와 빌드(노드 하나 측정과 같다), Cilium chart(`cilium-1.20.4.tgz`, 공식 배포본), rapids4의 wrk2 빌드(DSB용).

## 현재 inter-node DPUMesh sweep

### 읽기 전용 바이너리 캐시

Host의 `bin/lib/grpc`, DPU의 `lib`, crypto owner 및 proxy/mock 실행 파일은
각 노드의 `/opt/dpumesh-ob-binary-cache/v1`에 SHA-256과 읽기/실행 권한별로 저장한다.
처음 사용하거나 내용이 바뀐 파일만 복사하며, 이후 실행 디렉터리에서는 캐시를 링크한다.
캐시 파일에는 쓰기 권한이 없으며, Host 앱 Pod에도 캐시 경로를 읽기 전용으로 마운트한다.
빌드 원본과 캐시는 별도 파일이므로 재빌드가 실행 중인 바이너리를 변경하지 않는다.
양쪽 Host의 Go 앱 네 개는 jet2 원본의 해시로 확인하고, 해당 노드에 캐시가 없을 때만 전송한다.

매 회차 원본 및 캐시의 해시 검사는 수행한다. 손상된 캐시는 실행을 중단하며,
캐시는 실험 정리 후에도 남는다. 결과의 `<node>-binary-cache.json`에 파일별 해시,
캐시 경로와 재사용 여부를 기록한다. 따라서 첫 실행은 복사 비용이 발생하며,
후속 실행에서도 해시 계산 시간은 필요하다.

Pod/ResourceClaim, topology, 실행 설정, 인증서, 측정 helper 및 runtime 상태는
이 캐시로 재사용하지 않는다. 기존처럼 회차별로 준비하며, 인증서는 실행 디렉터리로 복사한다.
캐시 정리가 필요하면 이를 참조하는 Pod와 DPU runtime이 모두 종료된 후 수행한다.

`run_dpumesh_sweep.py`와 `dpumesh/`는 위 과거 baseline harness와 별도로, 현재 testbed의 native ABI6 / node-H2 / inline IPsec 경로를 측정한다.
Pod replica/배치와 DPUMesh 실험 설정은 **[../config_inter.yaml](../config_inter.yaml)** 한 곳에서 설정한다.
현재 기본 배치는 Frontend 5개, Checkout 1개, Recommendation 5개가 jet1(11 Pods),
나머지 서비스와 Redis가 jet2(10 Pods), 총 21 Pods다.
노드 간 요청 방향은 jet1 → jet2이며,
Frontend → Checkout/Recommendation 호출은 jet1 내부에서 처리한다.
서비스별 Pod 수와 배치는 manifest, 실행 계획, 배포 완료 검사, 노드별 SF 필요 수에 반영된다.
`replicas`와 `node`를 지정하면 해당 서비스의 모든 Pod가 한 노드에 배치된다.
`replicas_per_node`를 지정하면 노드마다 Pod 수를 정할 수 있다. Python 환경에 PyYAML이 필요하다.

```yaml
services:
  frontend: {replicas: 2, node: jet1}
  checkoutservice: {replicas_per_node: {jet1: 1, jet2: 1}}
  # 나머지 서비스 항목도 config_inter.yaml에 모두 유지한다.
```

부하 생성기는 각 frontend Pod가 배치된 노드의 NodePort로 요청을 보낸다.
[`config_inter_scale.yaml`](../config_inter_scale.yaml)은 노드마다 앱 Pod 10개와 Redis Pod 1개를 배치한다.
`redis-cart: {primary: jet2, replica: jet1}`에서 기존 Redis Service는 primary만 선택하고,
두 Cart Pod는 이 Service로 읽고 쓴다. 실행기는 replica의 초기 동기화가 끝나면 측정을 시작한다.
단일 Redis Pod 배치는 기존 `{replicas: 1, node: jet2}` 형식을 사용한다.
이 설정의 `experiment.lb.peer_direction: bidirectional`은 서비스마다 두 노드의 백엔드를
같은 VIP에 등록한다. W15 DPUMesh는 요청 방향마다 15개씩 총 30개의 RDMA/HTTP/2 lane을
미리 준비한다. 이 모드는 `peer_mapping: fixed`와 양쪽 DPU의 양방향 지원 proxy 빌드가 필요하다.
Frontend는 최대 149개, 양방향 모드의 각 백엔드는 최대 32개이며, 실제 배포에는 노드별 SF 여유와 runtime 용량이 필요하다.

기본값인 `peer_direction: forward`에서는 Catalog/Currency/Recommendation의 replica별 Service를
유지하며 다른 백엔드는 배치된 노드마다 VIP 하나를 사용한다. 로컬 백엔드가 있으면 해당 노드로
호출하며, 백엔드가 한 노드에만 있으면 그 노드로 호출한다. 해당 모드의 W15 node pool은
`jet1 → jet2` 요청을 허용하며 반대 방향 RPC가 생기는 배치는 준비 단계에서 거부한다.

DPU마다 15 workers(CPU1–15), control/dispatcher CPU0을 사용한다.
기존 `boutique.js`의 요청 mix를 유지하며, YAML의 `experiment.measurement`에 지정한
RPS·warmup·main 길이로 각 RPS를 1회씩 실행한다. 현재 inter-node 예시는 7K RPS,
5초 warmup + 30초 main이다. `experiment`가 없는 기존 services-only YAML은
100/250/500 이후 1K–10K를 250 RPS 간격으로 실행하는 과거 기본값을 사용한다.
Linkerd와 같은 HTTP 실패율과 지연 기준으로 상위 부하를 중단한다. k6 실행 실패나 DPU transport 또는 worker 손실 시에도 중단한다. Timed point를 자동 재시도하지 않는다.

저장소 루트에서 준비만 하려면 다음을 실행한다. `--run`을 추가하면 원격 설정·배포·측정·복구를 수행한다.

```sh
python3 measurement/two_node/ob/scripts/run_dpumesh_sweep.py \
  --config measurement/two_node/ob/config_inter.yaml \
  --output bench-results/ob-dpumesh-NEW-RUN \
  --access-module /path/to/private/access.py
```

`--config`를 생략해도 위 YAML을 사용한다. 결과 폴더의 `config.yaml`에 입력을 복사하고,
기본값·CLI override를 모두 반영한 `effective-config.yaml`, `plan.json`,
`expected-runtime-env.json`, `manifest-rdma.json`, `call-graph.csv`를 생성한다.
직접 TCP 템플릿만 생성하려면 다음을 사용한다(원격 작업 없음).

```sh
python3 measurement/two_node/ob/scripts/k8sob/gen.py tcp \
  --config measurement/two_node/ob/config_inter.yaml > /tmp/ob-tcp.yaml
```

`gen.py`에 `--config`를 주면 기존 `N_FE/N_CAT/N_CUR/N_REC`, `NODE`, `ONLY` 설정보다 YAML을 우선한다.
`--config` 없는 과거 baseline 생성 경로는 기존 환경변수 방식을 유지한다.

1K–5K RPS를 1K 간격으로 한 번씩 측정하려면
`--rates 1000 2000 3000 4000 5000 --run`을 추가한다.
각 점의 warmup/main 길이는 YAML 설정을 따르며, 위 중단 조건은 유지한다.

intra-node OB의 forward DMA를 Pod 세션별 DPA thread로 다중화하려면
`--config measurement/two_node/ob/config_intra.yaml --dpa-mux 64`를 사용한다.
`--dpa-mux`는 ARM worker 수가 아니라 DPU당 forward session-thread 용량이며,
기본값은 64이며, 0은 기존 연결별 DPA thread 경로를 재현한다. 양수는 128 이하이고
가장 많은 SF 앱을 배치한 노드의 앱 수 이상이어야 한다. 값은 `plan.json`과
실제 runtime의 `DMESH_DPA_MUX`에 기록된다. 이전 17-Pod intra-node 진단에서 32를
사용하면 실제 forward DPA thread는 16개였다(Redis 제외). 이 옵션은
Pod의 비특권/SF 할당이나 15개 ARM worker 설정을 변경하지 않는다.

접속 모듈은 `remote(node, command, data=None, timeout=120, check=True) -> bytes`를 제공하며 node 이름은 `jet1`, `jet2`, `jet1dpu`, `jet2dpu`다.
기본 `dpumesh/ssh_access.py`는 공개키 SSH와 원격 sudo 비밀번호 인증을 사용한다.
non-root 목적지마다 첫 호출 시 터미널에서 비밀번호를 입력받아 해당 Python 프로세스의 메모리에만 보관한다.
비밀번호는 SSH stdin으로 전달하며 설정·결과 파일·환경변수·명령행 인자에 저장하지 않는다.
원격 Python이 입력을 분리한 뒤 `sudo -S -v`로 인증하고, 같은 부모 프로세스에서
`sudo -n`으로 명령을 실행하므로 파일 업로드와 `python3 -`의 stdin을 보존한다.
일반적인 sudo timestamp 정책이 필요하며 `timestamp_timeout=0`처럼 즉시 인증을 만료시키는 정책은 지원하지 않는다.
root SSH는 비밀번호 입력을 생략한다. 잘못된 비밀번호는 명령을 실행하지 않고 오류로 처리한다.
DPUMesh 자동 cleanup은 익명 파이프로 부모의 메모리 인증 정보를 전달받아 비밀번호를 다시 요청하지 않는다.
환경변수에는 파이프 FD 번호만 전달하며, 자식은 읽은 직후 FD를 닫는다.
자동 cleanup에서 인증 정보가 없거나 인증이 실패하면 재입력 대기 대신 오류를 기록한다.
부모가 종료된 뒤 별도로 실행하는 수동 cleanup은 메모리 인증 정보가 없으므로 다시 입력해야 한다.
터미널 없는 무인 실행은 별도 `--access-module`을 사용한다. `NOPASSWD: /bin/bash` 설정은 필요하지 않다.
원격 fixture 이름이 고정돼 있어 testbed에서 동시에 한 실행만 허용한다. 기존 `state.json` 또는 timed points가 있는 결과 폴더는 다시 실행하지 않는다.
원격 artifact 경로와 검증된 runtime/binary의 기본 위치는 `dpumesh/lab.py`, `runtime.py`, `execute.py`에 있다.

현재 sweep의 기본 Pod identity는 **host-SF/DRA**다. Redis를 제외한 모든 앱 Pod(기본 10개)가
각각 `sf.dpumesh.io` DeviceClass의 ResourceClaim을 요청한다. DRA가 주입한
`DPUMESH_DEV`로 접속하며, DPU는 `DMESH_FUNCTIONS=host-sf`로 PF0의 SF endpoint를 연다.
기존 `dpumesh.io/channel` 요청과 host-agent slot 설정은 사용하지 않는다.
`function=`과 `node_pool=`을 포함한 서명 topology를 1초 주기로 확인해 변경 시 갱신한다.
Pod IP가 생기기 전에도 할당된 claim을 게시하므로 DRA prepare가 기다리는
`FUNCTION_READY`를 충족할 수 있다.

실행 전에는 다음을 준비해야 한다. `--run`은 이 조건을 먼저 확인하며,
준비되지 않았을 때 기존 PF 경로로 전환하지 않는다.

- 두 Host에 실행 중인 `node/dra`와 `sf.dpumesh.io` DeviceClass.
  DRA는 `--parent-pci 0000:0b:00.0`으로 제한하고, 각 paired DPU의
  `--dpu-address 192.168.100.2:4795`에 연결한다. 인증서는 기존
  `/etc/dpumesh/local-tls` DPU 인증서와 node client 인증서에 맞춰 설정한다.
  4795는 기존 host-agent가 쓰는 4791과 분리한 DRA control 포트다.
- PF0에서 `plan.json`의 `sf_per_node`만큼 사용 가능한 host SF(Redis 제외).
  기본 YAML에서는 jet1 3개, jet2 7개가 필요하다.
  [SF fixture](../../../sf-identity/README.md)의 준비 절차를 따르되 PF0용으로
  필요한 pool 크기를 준비한다.
  SF pool은 proxy와 DRA driver 시작 전에 준비한다. 이 sweep은 SF 하드웨어 pool을 생성하거나 삭제하지 않는다.
- 각 Host의 `/opt/dpumesh-sf/lib/`에 현재 `feature/peer/per-node`의 Host library,
  각 DPU의 `/opt/dpumesh-sf-runtime/`에 같은 버전의 `lib/`,
  `linkerd2-proxy/target/release/`의 proxy 및 mock 바이너리, `dpumesh_crypto_owner`,
  `linkerd2-proxy/scripts/`와 mock identity data를 포함한 runtime.
  위치는 `--host-build`와 `--dpu-runtime`으로 바꿀 수 있다.
  이전 측정의 고정 proxy 및 Host library를 재사용하지 않으며 실제 SHA256을 기록한다.

rapids4의 새 클러스터에서 SF 사전 설정도 함께 수행하려면 다음과 같이 실행한다.

```sh
python3 measurement/two_node/ob/scripts/run_dpumesh_sweep.py \
  --config measurement/two_node/ob/config_inter.yaml \
  --output bench-results/ob-dpumesh-inter-new \
  --setup-sf --run
```

`--setup-sf`는 `sf.dpumesh.io` DeviceClass, `jihoon/ob-sf-dra` ServiceAccount와 전용
ClusterRole/Binding을 준비한다. 필요한 Host에서 `ob-sf-dra-rapids4.service`를 시작하고
선택된 배치에 충분한 SF가 게시될 때까지 기다린다. `--sf-dra-kit`의 기본값은
`/opt/dpumesh-ob-sf-support-1205-0541`이다. 이 디렉터리에 DRA 바이너리,
`selected-functions`, DPU runtime과 호환되는 TLS 파일이 있어야 한다.
기존 `ob-sf-dra-1205-0541.service` 교체가 필요한 경우 활성 claim이 없는 상태에서
`--replace-sf-dra`를 추가한다. 게시가 충분한 Host는 기존 DRA를 재사용한다.
등록한 리소스와 DRA 서비스는 이후 sweep에서 재사용할 수 있다.
신규 DRA용 API 토큰은 24시간을 요청하며, Host의 root 전용 kubeconfig에 저장된다.
SF 하드웨어 pool과 Host/DPU 빌드는 사전에 준비한다.

매니페스트는 `--run` 없이도 생성·검토할 수 있다. SF 설정 변경 후 실제 testbed의
할당·해제 및 two-node E2E 검증은 별도로 실행해야 한다.

2026-12-02 실행은 100 RPS 첫 점에서 drop/지연 기준에 걸려 상위 부하를 중단했다. 정상 처리 용량 곡선으로 해석하지 않는다.
실제 설정, 과거 baseline과의 NodePort·측정 구간 차이, 원시 로그와 CPU 사용량은 [결과 보고서](../../../../bench-results/ob-dpumesh-sweep-20261202/report.ko.txt)에 있다.


OB 실행 노드와 부하 발생기
-----------------------

두 sweep runner는 YAML 서비스 배치로 실험 호스트를 선택한다.

| 설정 | 실험 Host | DPUMesh DPU | 부하 발생기 |
|---|---|---|---|
| `config_intra.yaml` | jet2 | jet2dpu | rapids4 |
| `config_inter.yaml` (기본값) | jet1, jet2 | jet1dpu, jet2dpu | rapids4 |

intra-node YAML은 모든 서비스를 jet2에 둔다. jet1만 사용하는 배치는 거부한다.
Pod의 nodeSelector, Ready 확인, CPU SMT/2.3GHz 설정과 복구, quiet 검사,
CPU 수집 및 DPUMesh 런타임/서명 topology는 선택한 노드만 사용한다.
intra-node topology에는 jet1이나 inter-node pool을 넣지 않는다.
Kubernetes 명령은 rapids4의 `<loadgen_home>/.kube/config`로 실행하고, k6도 항상
rapids4의 `controller_user` 계정에서 실행한다. sweep 제어 Python과 DPUMesh topology
생성·서명·배포도 rapids4에서 실행하며, jet2를 SSH 경유지로 사용하지 않는다.
kubectl은 rapids4의 기존 사용자 kubeconfig를 사용한다. 해당 계정에 벤치 리소스 관리 권한이 있어야 한다.
rapids4 접속과 k6 실행 파일을 배포 전에 확인하며 호스트 loadgen으로 대체하지 않는다.
실험 대상은 `plan.json`의 `hosts`, `experiment`, `loadgen`, `orchestrator`에 기록한다.
`orchestrator-preflight.json`에는 실제 실행 호스트·계정·PID를 기록한다.
배포 전에 API endpoint `10.200.0.4:6443`(현재 kubeconfig), 유일한 control-plane 노드 `rapids4`,
그리고 apiserver/controller-manager/scheduler/etcd의 rapids4 배치와 Ready를 확인한다.
기존 rapids4 주소 `rapids4.snu.ac.kr:6443` 및 `147.46.78.169:6443`도 허용한다.
jet2의 admin.conf를 복사한 것만으로는 검증을 통과하지 않는다.
runner 자체가 기존 클러스터를 이전하거나 membership을 변경하지는 않는다.

```sh
# 준비만 수행. 실제 배포/측정은 --run을 명시해야 한다.
python3 measurement/two_node/ob/scripts/run_linkerd_sweep.py \
  --config measurement/two_node/ob/config_intra.yaml --output bench-results/ob-linkerd-intra-NEW
python3 measurement/two_node/ob/scripts/run_dpumesh_sweep.py \
  --config measurement/two_node/ob/config_intra.yaml --dpa-mux 64 --output bench-results/ob-dpumesh-intra-NEW
# inter-node는 두 명령의 --config를 config_inter.yaml로 변경한다.
```

rapids4에서 제어 스크립트 실행
-----------------------------

`--run`은 rapids4에서만 허용한다. jet2에서 실행하면 배포나 CPU 설정 변경 전에
실패한다. `--run` 없는 준비는 어느 머신에서든 가능하다. 출력 디렉터리는 rapids4의
로컬 경로이며 실행마다 새 경로를 지정한다. 이전 결과 디렉터리의 사본 스크립트는
자동으로 갱신되지 않으므로 새 runner로 새 실험 디렉터리를 생성한다.

rapids4에 현재 checkout을 준비한다. 실행에 필요한 소스는 다음과 같다.

- `measurement/two_node/ob/config_inter.yaml`, `config_inter_scale.yaml`, `config_intra.yaml`, `scripts/`
- `bench/peer-e2e/run-dpu.sh`, `controller/*.py`

OB W15 런타임 환경은 `scripts/dpumesh/runtime.py`의 설정과 현재 실험 plan으로 구성한다.

저장소 상대 경로를 유지해서 복사한다. 비밀번호 helper, 개인키, 과거 실행용
`signer.seed`는 소스 패키지에 포함하지 않는다. Python에는 PyYAML·cryptography가 필요하다.
기존 호스트/DPU의 앱 바이너리와 SF runtime은 해당 노드에 그대로 둔다.

권장 실행 계정은 rapids4의 `controller_user`다. 다른 일반 계정으로 시작하면
로컬 kubectl/k6를 실행할 `sudo -n -H -u <controller_user>` 권한이 필요하다.
root로 실행하면 해당 로컬 명령에 `runuser -u <controller_user>`를 사용한다.
로컬 계정 전환 함수는 비밀번호를 요청하지 않는다. 원격 SSH adapter의 sudo 인증과는 별개이며,
sudo 정책은 스크립트에서 변경하지 않는다.

기본 SSH adapter는 **rapids4의 실행 계정**에서 각 실험 노드로 접속한다.

| 환경변수 | 기본 SSH 대상 |
|---|---|
| `DMESH_BENCH_JET1` | `jihoon@jet1.snu.ac.kr` |
| `DMESH_BENCH_JET2` | `jihoon@jet2.snu.ac.kr` |
| `DMESH_BENCH_JET1DPU` | `root@jet1-dpu` |
| `DMESH_BENCH_JET2DPU` | `root@jet2-dpu` |

접속은 공개키 인증을 사용하며, non-root 원격 계정은 일반 sudo 권한과 터미널 비밀번호 입력이 필요하다.
DPU의 실제 주소/ProxyJump는 rapids4의 SSH config 또는 위 환경변수로 지정한다.
암호 인증이 필요하면 rapids4용 private adapter를 `--access-module`로 지정한다.
이 adapter도 jet2를 로컬 머신으로 취급하면 안 된다. jet2에 있던 기존 password
helper/socket을 그대로 참조하지 않는다. intra-node 실행은 jet1/jet1dpu adapter를 호출하지 않는다.

```sh
# rapids4의 준비된 checkout에서 실행. 실제 부하는 --run을 붙일 때만 시작한다.
python3 measurement/two_node/ob/scripts/run_linkerd_sweep.py \
  --config measurement/two_node/ob/config_inter.yaml --output bench-results/ob-linkerd-NEW
python3 measurement/two_node/ob/scripts/run_dpumesh_sweep.py \
  --config measurement/two_node/ob/config_inter.yaml --output bench-results/ob-dpumesh-NEW
# 측정과 cleanup 종료 후 jet2 등 분석용 머신에서 결과를 가져온다.
# rsync -a jihoon@rapids4.snu.ac.kr:/absolute/checkout/bench-results/ob-linkerd-NEW/ bench-results/ob-linkerd-NEW/
```

Host에는 노드 설정과 예약된 CPU snapshot 수집만 요청한다. 카운터를 읽는 짧은
수집 프로세스는 여전히 해당 노드에서 실행된다. rapids4의 제어 작업과 k6는 함께
실행되므로 기존 loadgen CPU 및 dropped-iteration 검사는 계속 적용한다.

같은 배치로 다른 TCP baseline 실행
---------------------------------

```sh
mesh=cilium
python3 measurement/two_node/ob/scripts/run_linkerd_sweep.py \
  --mesh "$mesh" --config measurement/two_node/ob/config_inter_scale.yaml \
  --output "bench-results/ob-${mesh}-inter-scale-$(date +%Y%m%d-%H%M%S)" --run
```

`--mesh` 값은 `linkerd`, `cilium`, `istio-sidecar`, `istio-ambient`, `no-mesh`다.
새 모드는 YAML의 배치와 `experiment.measurement` 부하·측정 시간을 사용하며
`--rates 500 1000 1500`으로 부하만 덮어쓸 수 있다. Linkerd의 기본 부하 목록은
기존 스크립트와 같다. `--run`을 빼면 Pod 매니페스트와 정책만 생성한다.

`cilium`은 현재 Cilium에 실험 Pod만 선택하는 HTTP/gRPC L7 정책을 추가한다.
클러스터의 인증·암호화·Envoy 설정을 사용하며 주요 설정을 `mesh-preflight.json`에 저장한다.
`istio-sidecar`는 준비된 Istio injector를 사용한다. `istio-ambient`는
두 실험 노드에 Istio CNI와 ztunnel이 필요한 L4 모드다. `no-mesh`는
클러스터 CNI 위의 일반 TCP다. 실행 중 생성한 mesh 정책은 실험 리소스와 함께 삭제된다.


Kubernetes control plane 준비
-----------------------------

기존 측정은 jet2의 Kubernetes control plane을 사용했다. 새 runner는 rapids4에
control plane이 실제 구성되어 있어야 실행된다. `plan.json`에 `control_plane`과
`api_endpoint`를 기록한다. mesh control plane(Linkerd identity/destination 등)은
Kubernetes control plane과 별개이며 이 변경이 자동으로 옮기지는 않는다.

새 클러스터용 설정은 `cluster/rapids4-kubeadm.yaml`, 초기화 스크립트는
`cluster/init-rapids4.sh`다. rapids4의 kubeadm/kubelet/containerd 준비 후 그 머신에서
`sudo bash init-rapids4.sh --init`으로 초기화한다. Kubernetes v1.34.11,
rapids4 주소 10.200.0.4, Service CIDR 10.96.0.0/12, Pod CIDR 10.244.0.0/16을
사용한다. 주소가 변경됐다면 YAML의 advertiseAddress와 SAN을 먼저 수정한다.
기본 control-plane taint를 유지하여 OB 앱이 rapids4에 배치되지 않게 한다.

이 스크립트는 기존 jet2 클러스터의 etcd/인증서/리소스를 이전하는 도구가 아니다.
기존 클러스터 상태가 있는 rapids4에는 초기화를 거부하며 `kubeadm reset`을 실행하지 않는다.
별도 이전 작업에는 기존 리소스/상태 보존, 새 클러스터 CNI 설치, jet1/jet2의 worker 가입,
Linkerd와 DRA/SF 지원 리소스 구성이 필요하다. worker 가입 명령은 rapids4에서
`sudo kubeadm token create --ttl 30m --print-join-command`로 생성한다.

노드 간 데이터망 고정
---------------------

`cluster/network.yaml`이 두 worker의 Cilium VXLAN underlay 설정이다.
Pod replica/배치는 `config_inter.yaml` / `config_intra.yaml`에서 관리한다.
현재 Kubernetes와 Cilium은 jet1의 `10.200.0.1`과 jet2의 `10.200.0.2`를
InternalIP로 광고한다. 두 주소는 각 worker의 200Gbps PF0(`ens4f0np0`)에 있으므로,
상대 worker에는 같은 서브넷의 직결 경로로 접속한다. k6는 frontend가 배치된 worker의 관리 IP와 NodePort를 사용한다.

각 worker에서 다음 명령으로 PF0 주소, 링크 속도 및 상대 worker까지의 직접 경로를 확인한다.

```sh
python3 measurement/two_node/ob/scripts/cluster/configure-network.py
```

관리 IP를 InternalIP로 광고하는 별도 클러스터에서는 해당 주소를 `node_ip`로 지정하고
`--apply`로 PF0 next hop을 사용하는 /32 경로를 설치할 수 있다.

두 sweep runner는 `network.yaml`을 결과 디렉터리에 복사하고 `plan.json`에도 기록한다.
inter-node 실행 전 Cilium VXLAN 모드, Kubernetes/Cilium tunnel endpoint, 양쪽 PF0 주소·속도,
peer 경로 및 응답을 검사한다. 관리 NIC 경로라면 Pod 배포 전에 실패한다.
검사 결과는 `network-preflight.json`에 보존한다. DPUMesh에도 같은 클러스터 조건을 요구한다.
intra-node에서는 worker 간 경로 검사를 생략하므로 jet1에 접속하지 않는다.

물리 NIC를 맞춰도 Linkerd의 TCP/VXLAN과 DPUMesh의 SF/RDMA는 서로 다른 데이터 경로다.
실측 비교 시 NIC 및 DPU counter로 실제 트래픽 경로도 함께 확인한다.
참고: [Cilium agent 설정](https://docs.cilium.io/en/stable/cmdref/cilium-agent/).

DPUMesh `--host-build`에는 `lib/libdpumesh.so.6`와 `grpc/libdpumesh_stream.so`가 필요하다.
앱은 실험 전용 경로에 복사한 gRPC stream 라이브러리를 사용하며, 특정 호스트의
`/home/jukebox/DPUMesh/build/grpc-abi6` 경로에 의존하지 않는다.

Flow LB와 과부하 기반 migration·scale-out
-----------------------------------------

`config_inter.yaml`의 `services`는 Pod 배치, `experiment`는 실행 설정이다.
기본 LB는 `least-instr`이고 `statistics.interval_ms`(1000ms)가 flow 집계 및 peer 게시 주기를 정한다.

Inter-node 매핑은 `experiment.lb.peer_mapping`에 `fixed`(기본 1:1) 또는 `p2c`(1:2)로 지정한다.
`experiment.lb.p2c_alpha`의 범위는 0~1이며 기본값은 0.35다. 비교 가능한 부하 표본이
있을 때 0은 50:50, 1은 전체 역부하 비율을 반영한다.
Runner는 두 값을 두 DPU에 동일하게 전달하고 `expected-runtime-env.json`에 기록한다.
Flow OPEN은 로컬 placement 정책을 사용하고, 원격 부하는 RPC별 P2C lane 선택에 반영한다.

```yaml
experiment:
  autoscale:
    enabled: false
    saturation_instr_ps: 2200000000
    overload_pct: 80
    overload_periods: 2
    load_ms: 1000
    cooldown_ms: 3000
    flow_cooldown_ms: 30000
    steer_ms: 5000
```

`--autoscale` 또는 `experiment.autoscale.enabled: true`로 `main`의 과부하 정책을 켠다.
기본 임계값은 1.76G instructions/s이며 연속 두 부하 보고가 기준을 넘으면 먼저
migration으로 부하를 낮춘다. 부하가 남으면 가장 큰 나머지 flow의 목적지에 flow 수를
한 개 늘리는 SCALE을 요청한다. Worker 보고 주기는 `load_ms`를 따르며 peer stat 교환과 독립적이다.
OB runner는 READY age 기반 migration·scale 타이머를 0으로 전달한다.

Go 단일 주소 클라이언트는 `main`의 `dmeshgrpc.DialOptions` 또는 `ScaleOption`이 들어간
바이너리에서 일반 IP:port target으로 SCALE을 적용한다. 빌드에 이 변경을 포함해야 하며
클라이언트가 SCALE을 실제 적용했는지는 `applied` ACK로 확인한다.

`warmup_s + duration_s` 동안 하나의 k6 시나리오로 연속 부하를 보낸다.
HTTP 요약에는 워밍업 종료 이후 측정 종료 전에 시작한 요청의 완료 결과가 들어간다.
CPU 스냅샷과 RPS 분모는 `duration_s` 기준이다.
`stats_interval_ms`로 완료 시각 기준 CSV 간격을 설정하며, `0`이면 CSV 출력을 끈다.
`warmup_s`와 `duration_s`는 양의 정수다.
`between_points_s`는 RPS point 사이 대기 시간이다. workload mix와 중단 조건은 유지한다.
`quiet`에서 유휴 검사 간격·구간 수·대기 한도·Host별 CPU 기준을 바꿀 수 있다.
`runtime`에서 Host/DPU 빌드 경로와 DPA mux를 지정한다. worker 수는 기존 W15를 유지한다.

우선순위는 **명시한 CLI > YAML > services-only 호환 기본값**이다.
`--autoscale` / `--no-autoscale`과 `--worker-instr` / `--no-worker-instr`은 YAML 값을 덮어쓴다.
입력 파일은 `config.yaml`, 최종 해석된 단일 설정은 `effective-config.yaml`,
실제 전달할 DPU knob는 `expected-runtime-env.json`에 저장한다.
runtime 기동 전 이 knob를 모두 명시해 과거 환경변수의 숨은 override를 제거하고,
부하 시작 전 저장된 실제 환경과 plan이 일치하는지 검사한다.

실험 없이 준비 결과만 확인하려면 아래처럼 `--run` 없이 실행한다.

```sh
python3 measurement/two_node/ob/scripts/run_dpumesh_sweep.py \
  --config measurement/two_node/ob/config_inter.yaml \
  --output /tmp/ob-config-preview
```

native 앱은 SF와 Pod IP의 signed topology가 배포된 뒤 채널을 열도록
`startup-release` gate를 기다린다. 이전의 Pod 시작/identity publication race로 인한
채널 생성 timeout을 피하기 위한 것이며 측정 warmup/본 구간 길이는 YAML 설정을 따른다.
