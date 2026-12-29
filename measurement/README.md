# DPUMesh 측정 데이터

이 폴더(`measurement/`)가 그대로 공유하는 측정 데이터다. 측정 하나가 폴더 하나이고, 모든 폴더가 같은 구조다.

| 폴더 | 내용 |
|---|---|
| `raw/` | 잰 값(`points.csv` 등), 그림마다 그린 값(`fig_<그림>.csv`), `README.md`(파일마다 왜 있는지와 열의 뜻), CPU를 항목으로 나눈 측정은 `CLASSIFICATION.md`(분류 기준) |
| `fig/` | 그림(png, pdf)과 `README.md`(그림마다 말하는 것, 원소마다 있는 이유, 일부러 뺀 것) |
| `report/REPORT.md` | 무엇을 어떻게 쟀나, 결과, 측정하지 않은 것 |
| `scripts/` | raw와 그림을 다시 만드는 script와 측정 harness의 사본 |

그림 안에는 설명 글이 없다. 설명은 `fig/README.md`에 있다.

## 측정 묶음

| 폴더 | 묻는 것 | 측정일 |
|---|---|---|
| `ob/` | 노드 하나 baseline: Online Boutique 26 pod에서 no sidecar(mesh를 쓰지 않는 구성)와 mesh 네 개(Linkerd, Istio sidecar, Istio ambient, Cilium)의 host CPU와 지연, 정책마다의 비용, 부하 곡선 | 11-11 |
| `dsb-patch/` | 같은 측정을 DeathStarBench hotelReservation(choibar fork) 30 pod에서 | 11-13 |
| `policy-split/` | service mesh proxy가 쓰는 host CPU는 어떤 일에 들어가나(OB, DSB, 노드 하나, 500·1,000·2,000 req/s) | 11-20 |
| `two_node/policy-split/` | 같은 분해를 두 노드 배치(frontend 서버(jet1)에 frontend pod, backend 서버(jet2)에 나머지 pod, 부하 생성기 rapids4)에서 | 11-23 |
| `two_node/ob/`, `two_node/dsb-patch/` | 두 노드 배치의 baseline: no sidecar와 mesh 네 개(Linkerd, Istio sidecar, Istio ambient, Cilium)의 host CPU와 지연, 부하 곡선 | 11-13 – 11-15 |
| `two_node/rpc/` | 두 노드 client/server(Fortio gRPC, client pod 서버(jet1), server pod 서버(jet2)): mesh 구조마다 두 서버의 CPU, 메시지 크기 세 가지 | 11-17 |
| `two_node/DESIGN.md` | 두 노드 측정의 설계(배치, waypoint 규칙, 곡선의 무릎 기준). 두 노드 REPORT들이 참조한다 | — |
| `strawman-cores/` | proxy를 DPU로 옮긴 설계 여섯 개를 DPU core 4개로 제한해 비교(OB, DSB): 최대 처리량, DPU CPU 분해, 같은 부하의 DPU CPU는 비슷한데 최대 처리량이 다른 이유, workload별 차이 | 11-20 – 11-25 |
| `microbench/` | 같은 설계들을 DPU core 1개, 가벼운 앱(Go gRPC echo)에서 | 11-20 – 11-25 |
| `dpumesh/` | DPUMesh 최종 코드(main + PR #13–#16): OB와 DSB의 부하 곡선(`ob`, `dsb-patch`와 같은 배치), 메시지 크기별 gRPC 호출 하나의 지연 | 11-18 |
| `no-dpa/` | DPA 없이 전송하는 두 설계(보내는 쪽이 각자 DMA를 냄, Arm core가 양방향을 냄)를 DPUMesh와 비교. `intra/`: 노드 하나(jet2), `microbench`와 같은 조건과 DPUMesh의 worker 설정(busy-poll 없음)에서 낮은 부하의 DPU worker core, 최대 처리량, 같은 부하의 지연과 host CPU. main + PR, 공유 클러스터. `inter/`: 같은 측정을 노드 둘(client jet1, server jet2, DPU마다 core 하나)에서, DPU 사이 RDMA까지 DPA 없이 | intra 12-07, inter 계획 12-08 |
| `dpa-read/` | DPA의 host read를 줄이는 두 장치(tail table, cursor cache)가 read 수와 DPA pass 시간을 얼마나 줄이나: 장치를 뺀 경우와 DMA benchmark(연결 1–32개, DPU core 1개)에서 비교 | 12-06 |
| `wake-batch/` | DPU worker가 event loop의 한 iteration(1회 반복)에 쌓인 completion을 모두 처리하지 않고 하나만 처리하면 core 1개 최대 처리량이 얼마나 떨어지나, 그리고 왜(worker loop counter, perf). core 1개 gRPC microbench, 공유 클러스터 | 12-07 |
| `desc-event/` | DPA가 DPU → host completion을 descriptor 하나하나의 event로 줄 때(descriptor를 자기 Sync Event의 값으로 씀)와 DPUMesh(slot ring + Sync Event로 깨움)의 최대 처리량, 지연, host CPU. `no-dpa/intra`와 같은 조건(DPU core 하나, busy-poll, mock control plane, 연결 하나), 2,000 간격 sweep 한 번씩 | 12-08 |
| `tcp-rtt/` | main 코드에서 host–DPU 전송만 TCP/IP로 바꾸면(strawman의 TCP 입구, pod마다 VF) gRPC 호출 하나의 RTT가 DMA보다 얼마나 긴가: 64 B – 256 KiB, 노드 하나(jet2), `no-dpa/intra`와 같은 조건(DPU core 하나, mock control plane, 연결 하나, DMA는 busy-poll) | 12-08 |
| `plot_figs.py` | 노드 하나 baseline 그림을 그리는 script(`ob`, `dsb-patch`의 raw에서) | — |
| `plot_figs_2n.py` | 두 노드 baseline 그림을 그리는 script(`two_node/ob`, `two_node/dsb-patch`의 raw에서) | — |
| `plot_figs_cs2n.py` | `two_node/rpc`의 그림을 그리는 script | — |

## 공통 조건

- **서버:** jet2(측정 대상)와 jet1, Intel Xeon 6515P 16 core. SMT off, core 2.3 GHz 고정, turbo off, uncore 고정, C6·C6P off.
- **kernel:** jet2는 11-20 이후 측정에서 6.8.0-149이고, 그 전 측정(`ob`, `dsb-patch`, `two_node/ob`, `two_node/dsb-patch`, `two_node/rpc`)에서는 6.8.0-146이다. 각 REPORT에 적었다.
- **DPU:** BlueField-3(Arm 16 core). DPU를 쓰는 측정 동안 `set_emu_param` 서비스를 멈췄다.
- **host CPU:** 측정 대상 서버의 `/proc/stat` busy core에서 로그인 세션(`user.slice`)을 뺀 값이다. 두 노드 측정의 그림은 두 서버의 합이다.
- **배포:** 구성마다 따로 배포했다. 점마다 한 번 쟀고, 반복한 경우는 각 REPORT에 적었다.
- **연결 한도:** 머신마다 값이 다르지만, 그림과 결론에 쓴 부하에서는 모두 실제로 연 연결 수보다 컸다. 머신 값은 2026-11-25에 읽었다.

  | | jet2 | jet1 | rapids4 (두 노드 부하 생성) | DPU |
  |---|---|---|---|---|
  | 프로세스당 파일 핸들 hard 한도 | 1,048,576 (컨테이너 524,288) | 1,048,576 | 1,048,576 | 1,048,576 |
  | 포트 범위 | 32768–60999 | 1024–65535 | 32768–60999 | 32768–60999 |
  | `tcp_tw_reuse` | 2 | 1 | 측정 중 1 (하네스가 켬) | – |
  | somaxconn / SYN backlog | 4,096 / 4,096 | 65,535 / 65,535 | – | 4,096 / 2,048 |
  | conntrack 최대 | 1,048,576 | 524,288 | 1,179,648 | – |

  - **부하 생성기:** wrk2는 `ulimit -n`을 hard 한도로 올리고 시작하고, k6(Go)는 스스로 올린다. 가장 빠듯한 곳은 rapids4의 포트다. `two_node/dsb-patch`의 가장 높은 부하(no sidecar 44,000 req/s)에서 연결 22,000개가 28,232개 중 78 %를 쓰고, 앞 점의 TIME_WAIT 포트는 `tcp_tw_reuse` 1로 다시 쓴다. connect 오류는 모든 측정에서 0이다.
  - **DSB 측정**(`dsb-patch`, `two_node/dsb-patch`, `policy-split`과 `two_node/policy-split`의 DSB, `strawman-cores` DSB의 host 쪽): 하네스가 배포마다 측정하는 컨테이너의 모든 프로세스(앱, sidecar, waypoint, ztunnel, cilium-envoy)를 524,288로 올렸다(run log의 `open-file limit raised`).
  - **OB 측정**(`ob`, `two_node/ob`, `policy-split`과 `two_node/policy-split`의 OB, `strawman-cores` OB의 host 쪽): 올리지 않았다. 컨테이너는 soft 1,024 / hard 524,288로 시작하고, Go 서비스는 스스로 올리지만 Linkerd proxy는 1,024로 돌았다(inbound listen backlog는 Linkerd 기본값 128). 곡선의 마지막 깨끗한 부하에서 frontend proxy 하나가 받는 k6 연결은 약 210개(노드 하나, 3,000 req/s, frontend 6개)와 270개(두 노드, 6,500 req/s, frontend 10개)다. 연결마다 2개를 쓰는 node proxy(ztunnel, cilium-envoy)는 1,343–2,789개 연결을 실패 없이 받았다(한도 값은 읽지 못했다). 과부하에서 k6 VU가 최대 8배로 늘면 이 한도에 닿을 수 있지만 곡선이 끝난 뒤다. 2026-11-25부터 OB 하네스도 같은 방법으로 올린다(`mesh-bench/overhead/run.py` `raise_nofile`).
  - **DPU의 proxy**(`strawman-cores`, `microbench`): sudo로 띄워 soft 1,024이고 proxy도 올리지 않는다. 부하 생성기의 연결은 DPU proxy를 거치지 않고, DPU proxy로 들어오는 연결은 OB 116개, DSB 38개, microbench 4개, closed loop 60개다.

## 용어

모든 폴더의 보고서, 그림, README, CSV의 이름 열에서 같은 것은 같은 이름으로 부른다. 괄호는 그림의 영어 이름이다.

- **no sidecar**(No sidecar): mesh를 쓰지 않는 기준 구성이다. 구성 키는 `N0-nosidecar`다.
- **L7 경로만**(L7 proxy path only, 짧게 L7): mesh의 L7 proxy 경로만 켠 구성이다.
- **정책 모두**(Every supported policy, 짧게 All): 그 mesh가 지원하는 정책(인가, header 조작, rate limit, access log, metrics, tracing 등)을 모두 켠 구성이다.
- **per-node, per-pod:** DPU에 proxy를 노드마다 하나 두는 배치와 pod마다 하나 두는 배치다(`strawman-cores`, `microbench`).
- **최대 처리량**(max throughput): drop·실패가 없고 p99가 1 s 아래인 가장 높은 부하다. DSB(`dsb-patch`, `two_node/dsb-patch`)에서는 실패가 wrk2 소켓 오류뿐인 부하(요청의 0.008 % 이하)도 넣는다. 그 밖에 측정마다 덧붙는 조건은 각 REPORT에 있다.
- **drop, 실패:** drop은 부하 생성기가 정해진 때 보내지 못한 요청(k6 dropped iterations), 실패는 응답이 오류인 요청이다.
- **req/s, calls/s:** HTTP 요청(OB, DSB)과 gRPC 호출(`microbench`, `two_node/rpc`)의 초당 수다.
- **CSV의 키:** `config`의 `N0-nosidecar`, `L2-l7` 같은 키는 이름과 달라도 그대로 둔다. 각 `raw/README.md`가 뜻을 적는다.

## 이 폴더 밖에 둔 것

| 것 | 이유 | 있는 곳 |
|---|---|---|
| 이전 설정으로 잰 데이터 | 같은 구성을 지금 설정(같은 binary, namespace, control plane 경로)으로 다시 쟀다 | `mesh-bench/results/measurement-legacy-*` |
| DPU 8 core strawman | 11-22 결정으로 뺐다 | `mesh-bench/results/measurement-legacy-20261122` |
| 두 노드 부하 곡선 확인 그림 | 측정이 맞는지 본 확인용 그림이다. 결과는 `two_node/policy-split` REPORT 2.1에 숫자로 있다 | `mesh-bench/results/measurement-legacy-20261125` |
| `no-dpa`, `dpa-read`, `wake-batch`에서 뺀 측정 | 묻는 것을 가를 수 없는 측정이다(두 가지를 함께 바꿨거나, 스위치가 실제로 바꾼 것이 없거나, 효과보다 측정 해상도가 거칠다). 각 REPORT의 마지막 절이 무엇을 왜 뺐는지 적는다. 그 폴더에는 12-08 정리 전의 세 폴더가 통째로 있다 | `mesh-bench/results/measurement-legacy-20261208` |
| 측정 원본(점마다의 summary, perf, 로그) | 크다. 각 REPORT의 파일 절이 원본 폴더 이름을 적는다 | `mesh-bench/results/` |
