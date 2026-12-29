# bench

논문의 측정과, 논문에는 없지만 중요한 측정을 다시 돌리는 스크립트. **경우 하나에 스크립트 하나**다.

## 이름 규칙

```
<논문에서의 자리>-<무엇을 재나>/run-<경우>.sh
```

| 앞부분 | 뜻 |
|---|---|
| `fig12a-`, `fig09-10-` | Figure 12a, Figure 9와 10 (번호는 두 자리) |
| `tab1-`, `appa3-` | Table 1, Appendix A.3 |
| `extra-` | 논문에 없음 |
| `build`, `common` | 측정이 아님: 빌드, 모두가 쓰는 스크립트 |

directory마다 `README.md`는 사용법, `case.sh`는 그 측정의 공통 조건, `run-*.sh`는 경우 하나다.

## 준비 (한 번)

`common/check.sh`가 **무엇이 없고, 그래서 어떤 측정을 못 하는지** 알려 준다. 필요한 측정의 것만 채우면 된다.

**1. 도구.** host: DOCA 3.5, Go 1.26, meson, ninja. DPU: DOCA 3.5, Rust 1.90(rustup), meson, ninja. DPU에는 인터넷이 없어도 된다.
앱 측정에는 host에 g++, cmake, docker, Node.js 22, `python3-dev`, `python3-yaml`도 있어야 하고, tab1에는 Rust 1.90과 docker가 있어야 한다.

**2. 소스.** 다른 자리에 두면 `common/rig.sh`의 변수로 알려 준다.

```sh
git clone --recurse-submodules -b feedback https://github.com/choibar/DPUMesh ~/DPUMesh
# 앱 측정만
git clone https://github.com/choibar/DeathStarBench ~/DeathStarBench-choibar
git clone -b dpumesh https://github.com/jukebox03/microservices-demo ~/microservices-demo
git clone -b v1.80.0 --depth 1 --recurse-submodules --shallow-submodules https://github.com/grpc/grpc ~/grpc-v1.80.0
```

**3. 접속.** 장비의 주소를 `common/rig.sh`에 맞춘다. DPU에 암호 없이 ssh가 되어야 하고, sudo 암호는 파일로 둔다.

```sh
install -m 600 /dev/null ~/.config/dpumesh-bench/pw -D && read -rs p && echo "$p" >~/.config/dpumesh-bench/pw
```

**4. 빌드.** `feedback/bench`에서:

```sh
build/build-host.sh && build/build-dpu.sh                       # 모두에 필요하다
build/build-dpu.sh linkerd                                      # fig04, fig15
ssh -t <DPU> 'sudo dpumesh-bench/deploy/scripts/create-sfs.sh -p 1 -s 32 -o 100 -R'   # TCP로 비교하는 측정. DPU가 켜질 때마다
```

**5. 앱 측정 (fig03, fig04cd, fig09-10, fig11).**

```sh
cmake -S ~/DPUMesh/integrations/grpc/cpp -B ~/DPUMesh/build/grpc -DCMAKE_BUILD_TYPE=Release -DDPUMESH_GRPC_SOURCE_DIR=$HOME/grpc-v1.80.0
cmake --build ~/DPUMesh/build/grpc --parallel
DPUMESH_ROOT=~/DPUMesh ~/microservices-demo/dpumesh/setup.sh    # 다른 언어의 서비스. 약 7분
build/build-apps.sh                                             # Go 서비스, HR 이미지
build/build-load.sh                                             # 부하를 주는 host에 k6, wrk2
```

클러스터에는 Linkerd edge-26.8.4, Istio 1.31.1(ambient 포함), Cilium 1.20.4가, host에는 `linkerd`와 `helm` 명령이 있어야 한다. 우리 설정은
`measurement/dsb-patch/scripts/overhead/`의 `istio*.yaml`, `cilium-values.yaml`, 설치 순서는 `ambient.sh`, `cilium.sh`다(jet2에 맞춰져 있다).

**6. 다른 branch.** fig12a, fig12b, appa3, `extra-wake-batch`, `extra-desc-event`는 `test/*` branch로 잰다: [build](build).

## 실행

```sh
common/host.sh check                         # host의 CPU 설정. 아무것도 안 나오면 맞다
fig12b-dpa-vs-arm/run-dpumesh.sh             # 결과: bench-results/feedback/<directory>/<경우>/
```

- host에서, 하나씩 돌린다. 스크립트는 자기가 띄운 것을 끝에 모두 내린다.
- 두 노드 측정(`fig11-`, `extra-two-node-echo`)은 빌드한 뒤 `common/two-node.sh copy`를 한 번 한다. fig11은 두 번째 노드에도
  OB가 같은 자리에 같은 방법으로 빌드되어 있어야 한다.

## DPUMesh를 띄우는 방법

[`deploy/install.sh`](../../deploy)로 설치하지 않고, 스크립트가 DPU에서 proxy를 직접 띄운다. DPU는 cluster 밖에 있다.

- **비교하는 측정은 이래야 한다.** 고치지 않은 Linkerd, Envoy, 다른 branch의 proxy처럼 `install.sh`가 설치하지 않는 것을 띄운다.
- **앱 측정(fig09-10, fig11)의 DPUMesh는 `install.sh`로 옮길 수 있다.** 옮기면 값을 다시 재야 한다. Pod들이 PF 하나를 함께 쓰는
  대신 SF를 하나씩 쓰고, DPU의 Arm core를 kubelet도 쓴다.

## 목록

| Directory | 재는 것 |
|---|---|
| [tab1-arm-vs-x86](tab1-arm-vs-x86) | Arm core 하나와 x86 core 하나 |
| [fig04ab-strawman-echo](fig04ab-strawman-echo) | Linkerd를 그대로 DPU로 옮겼을 때의 지연과 Arm cycle |
| [fig04cd-strawman-hr](fig04cd-strawman-hr) | 노드 공용 proxy의 worker 사이 부하 분산 |
| [fig08-load-metric](fig08-load-metric) | 부하 지표: CPU 사용률과 초당 instruction |
| [fig09-10-one-node](fig09-10-one-node) | 앱 두 개, 노드 하나 (Figure 3도 이 스크립트) |
| [fig11-two-node](fig11-two-node) | 앱, 노드 둘 |
| [fig12a-dma-vs-tcp](fig12a-dma-vs-tcp) | DMA와 TCP의 왕복 지연 |
| [fig12b-dpa-vs-arm](fig12b-dpa-vs-arm) | 전송을 누가 시키나: DPA, Arm, 보내는 쪽 |
| [fig13-selective-decoding](fig13-selective-decoding) | 필요한 header만 풀기 |
| [fig14a-scale-out](fig14a-scale-out) | 연결 하나를 여러 worker로 |
| [fig14b-migration](fig14b-migration) | 치우친 연결 옮기기 |
| [fig15-gains](fig15-gains) | 기법을 하나씩 켜기 |
| [tab3-dpa-cost](tab3-dpa-cost) | DPA 연산 하나의 비용 |
| [appa3-tail-table](appa3-tail-table) | tail table이 줄이는 DPA polling 시간 |
| [extra-dma](extra-dma) | DMA 경로만 |
| [extra-message-size](extra-message-size) | 메시지 크기별 지연과 최대 처리량 |
| [extra-wake-batch](extra-wake-batch) | 한 번 깰 때 처리하는 completion 수 |
| [extra-desc-event](extra-desc-event) | descriptor마다 event를 보내기 |
| [extra-two-node-echo](extra-two-node-echo) | 노드 사이 echo (RDMA) |

Table 2는 비용 계산이라 측정이 없다. 여기에 옮기지 않은 측정은 다음에 있다.

- 언어별 gRPC echo: [`bench/grpc`](../../bench/grpc). SF로 Pod를 구분하는 확인: [`bench/sf-identity`](../../bench/sf-identity)
- 정책별 CPU, 노드 둘의 HR과 메시지 크기: [`measurement`](../../measurement)의 `policy-split`, `two_node`. 측정할 때 쓴 스크립트 그대로라,
  장비와 계정이 고정되어 있다
