# fig11-two-node

Online Boutique를 두 노드에 나눠 두었을 때의 지연과 host CPU. frontend 4개, checkout, recommendation 6개가 두 번째 노드에, 나머지
서비스가 이 노드에 있다.

| 스크립트 | 경우 |
|---|---|
| `run-dpumesh.sh` | DPUMesh. 노드 사이는 RDMA(inline IPsec) |
| `run-{no-mesh,istio,linkerd,ambient,cilium}.sh` | 비교 대상 |

```sh
build/build-host.sh && build/build-dpu.sh && build/build-apps.sh ob
common/two-node.sh copy                                  # 빌드한 뒤 한 번. DPUMesh만 필요하다
common/host.sh fix && common/host.sh fix peer            # 두 host의 CPU 설정. 끝나면 restore
RATES="1000 3000 5000" fig11-two-node/run-dpumesh.sh     # 기본은 1,000 RPS
```

- **배포:** 자기 namespace(`$NS`)에 띄우고 끝에 모두 지운다. DPUMesh는 `common/two-node.sh`가 키, controller, 두 DPU의 proxy,
  두 host의 daemon까지 띄운다
- **DPUMesh의 proxy:** DPU마다 worker 15개, `DMESH_BUSY_POLL=0`, `DMESH_AUTOSCALE=1 DMESH_FLOW_PLACEMENT=least-instr
  DMESH_SATURATION_INSTR_PS=800000000`
- **부하:** 세 번째 host에서 k6로. 15초 준비 뒤 30초를 잰다. host CPU는 두 노드의 합이다

## 확인 (2026-12-28, 한 번씩)

1,000 RPS. 실패한 요청은 없었다.

| | p50 (ms) | p99 (ms) | host core: 두 번째 노드 + 이 노드 = 합 | DPUMesh의 host CPU는 이보다 |
|---|---|---|---|---|
| no-mesh | 3.7 | 6.8 | 2.5 + 2.3 = 4.8 | 25 % 적다 (논문 13.9 %) |
| istio | 11.6 | 20.6 | 4.2 + 3.8 = 8.0 | 55 % |
| linkerd | 7.7 | 13.7 | 3.7 + 4.0 = 7.7 | 53 % |
| cilium | 7.4 | 12.9 | 2.8 + 4.9 = 7.7 | 53 % |
| ambient | 11.9 | 21.3 | 3.2 + 6.1 = 9.3 | 61 % |
| dpumesh | 13.9 | 23.7 | 2.1 + 1.6 = 3.6 | |

논문은 istio, linkerd, cilium보다 39–53 % 적다고 쓴다. 논문의 최대 부하(p99 200 ms 안에서 9,000 RPS)는 재지 않았다.

## 주의할 점

- **두 노드의 PF0와 resource `dpumesh.io/channel`을 쓴다.** 다른 사람의 DPUMesh가 떠 있으면 돌리지 않는다.
- **논문의 데이터를 잰 runner(`measurement/two_node/ob/scripts`)는 이 스크립트와 두 가지가 다르다.** 그 runner의 ambient는 L4다
  (waypoint 없음). 논문 §6.1은 모든 mesh가 L7이라고 적고, 이 스크립트의 ambient는 L7이다(waypoint 2개, 이 노드에). 또 그쪽 DPU 빌드
  (`build_dpu_proxy.sh`)는 thin LTO, codegen-units 16, transport -O2다.
