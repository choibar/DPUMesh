# common

`run-*.sh`가 부르는 것. 직접 쓰는 것은 `check.sh`, `host.sh`, `two-node.sh copy`뿐이다.

| 파일 | 하는 일 |
|---|---|
| `rig.sh` | **장비의 주소, 계정, 경로를 모두 여기서 정한다.** 다른 장비면 여기만 바꾼다 |
| `check.sh` | 무엇이 없고, 그래서 어떤 측정을 못 하는지 적는다. 아무것도 바꾸지 않는다 |
| `host.sh check\|fix\|restore [peer]` | host CPU 설정: SMT, turbo, C6 끔, core 2.3 GHz, uncore 고정. `peer`는 두 번째 노드 |
| `lib.sh` | echo bench: proxy, 서버, 클라이언트를 띄우고 내린다 |
| `cluster.sh`, `apps.py` | 앱 bench: 클러스터의 자기 namespace에 올리고 부하를 준다. `apps.py`가 manifest를 만든다 |
| `two-node.sh copy\|up\|save\|down` | 두 노드의 DPUMesh: 키, controller, 두 DPU의 proxy, 두 host의 daemon |
| `dpu.sh` | DPU에서 도는 쪽: proxy, core·instruction 측정, `perf` |
| `tcp-path.sh` | strawman의 TCP 경로. Pod마다 PF1의 SF 하나 |
| `linkerd-cp.sh`, `relay.py` | DPU의 proxy를 클러스터의 Linkerd control plane에 잇는다 |
| `in-pod.sh` | Pod 안에서 노드의 프로그램을 daemon의 channel로 실행한다 |
| `header-load/`, `merge.py`, `report.py` | header를 붙이는 부하 프로그램, 결과 정리 |

## 바꿀 수 있는 것 (`rig.sh`)

계정은 실행한 사람의 것을 쓴다. ssh의 사용자 이름, `$HOME`, uid 모두 그렇다.

| 변수 | 기본값 |
|---|---|
| `RIG_PW` | `~/.config/dpumesh-bench/pw`: sudo 암호를 담은 파일 (mode 600) |
| `NS` | `<사용자 이름>-b`: 앱 bench가 만들고 지우는 namespace |
| `DPU`, `PEER`, `LOAD_HOST` | DPU, 두 번째 노드, 부하를 주는 host |
| `DPU_DIR`, `TREE`, `OUT` | DPU에 만든 directory, 쓸 checkout, 결과를 두는 곳 |
| `LOAD_DIR`, `PEER_DIR` | 부하를 주는 host와 두 번째 노드에서 우리 파일이 있는 directory |
| `OB_ROOT`, `HR_ROOT` | 두 앱의 checkout |
| `OB_NODE` | Node.js 22가 있는 directory. 기본은 PATH의 `node` |

측정 변수: `SECONDS_MEASURED`(재는 시간), `RATES` 또는 `RATE`(초당 요청).

## 주의할 점

- DPU에 proxy가 이미 떠 있으면 `run-*.sh`는 시작하지 않는다. 함께 쓰면 두 측정이 모두 틀어진다. host만 쓰는 사람은 알아채지 못한다.
- **`DMESH_SELECTIVE_H2`, `DMESH_SHARDED`, `DMESH_NGHTTP2`, `DMESH_QDELAY`는 `=0`이어도 켜진다.** 끄려면 변수를 없앤다.
- echo bench의 클라이언트와 서버는 Pod가 아니라 host process다. TCP 경로에서만 Pod처럼 network namespace를 하나씩 갖는다.
