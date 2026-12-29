# extra-two-node-echo

노드 사이의 echo 지연. 두 번째 노드의 Pod가 이 노드의 Pod를 부른다: host → DPU는 DMA, DPU 사이는 RDMA(inline IPsec).
64 B echo를 연결 하나로 정한 속도만큼 보낸다. DPU마다 Arm core 하나.

| 스크립트 | 경우 |
|---|---|
| `run-dpumesh.sh` | DPUMesh, 쉬지 않는 worker 하나씩 |

```sh
build/build-host.sh && build/build-dpu.sh
common/two-node.sh copy                    # 빌드한 뒤 한 번: 두 번째 노드와 그 DPU에 복사
RATES="1000 4000" extra-two-node-echo/run-dpumesh.sh
```

- **배포:** `common/two-node.sh`가 키, controller, 두 DPU의 proxy, 두 host의 daemon을 띄우고 끝에 모두 지운다.
  Pod는 자기 namespace(`$NS`)에 있고, channel을 `dpumesh.io/channel` resource로 받는다
- **쓰는 것:** 두 노드의 PF1과, DPU 사이의 PF0(`rig.sh`의 `RDMA_*`)

## 확인 (2026-12-28, 한 번)

| RPS | p50 | p99 |
|---|---|---|
| 500 | 1.3 ms | 1.9 ms |
| 4,000 | 1.8 | 2.3 |
| 8,000 | 2.8 | 3.6 |
| 12,000 | 4.4 | 5.7 |
| 16,000 | 9.0 | 11.5 |
| 20,000 | 넘침: 요청이 실패한다 | |

## 주의할 점

- **두 노드의 PF0와 resource `dpumesh.io/channel`을 쓴다.** 다른 사람의 DPUMesh가 떠 있으면 돌리지 않는다.
