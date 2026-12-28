# fig09-10-one-node

앱 두 개를 노드 하나에 올리고, 정한 부하에서 지연과 host CPU를 잰다. Figure 3, 9, 10이 이 측정이다.

| 스크립트 | 앱 |
|---|---|
| `run-ob-<mesh>.sh` | Online Boutique (기본 1,000 RPS) |
| `run-hr-<mesh>.sh` | Hotel Reservation (기본 4,000 RPS) |

`<mesh>`: `no-mesh`, `istio`, `linkerd`, `ambient`, `cilium`, `dpumesh`

```sh
build/build-apps.sh ob hr                                         # Go 서비스를 DPUMesh adapter와 함께
fig09-10-one-node/run-ob-dpumesh.sh                               # Figure 10의 한 점
RATES="1000 3000 5000 7000" fig09-10-one-node/run-ob-dpumesh.sh   # Figure 9의 곡선
```

- **Build:** `build-host.sh`, `build-dpu.sh`, `build-apps.sh`
- **배포:** 자기 namespace(`$NS`)를 만들고 끝나면 지운다. 배치는 `measurement/{ob,dsb-patch}/scripts`의 것과 같다
- **Mesh:** 모두 L7 경로를 지나고, 인가 정책은 없다. `POLICIES=istio-authz`(`l5d-authz`, `amb-authz`, `cil-authz`)로 켠다
- **DPUMesh의 proxy:** worker 15개, `DMESH_BUSY_POLL=0`, 정책과 discovery는 클러스터의 Linkerd control plane에서
- **부하:** 세 번째 host에서 연다(open loop). OB는 k6, HR은 wrk2. 15초 준비 뒤 30초를 잰다

## 확인 (2026-12-28, 한 번씩)

OB, 1,000 RPS. 괄호는 논문의 데이터다. 실패한 요청은 없었다.

| | p50 (ms) | p99 (ms) | host core |
|---|---|---|---|
| no-mesh | 4.8 | 12.0 (7.5) | 5.6 (8.5) |
| istio | 22.8 | 43.2 (38.6) | 10.4 (12.9) |
| linkerd | 12.9 | 25.1 (23.0) | 9.2 (11.7) |
| ambient | 18.9 | 35.1 (34.1) | 9.7 (12.3) |
| cilium | 9.8 | 18.8 (17.4) | 8.5 (11.1) |
| dpumesh | 12.9 | 21.0 (23.4) | 5.3 (7.9) |

HR, 4,000 RPS:

| | p50 (ms) | p99 (ms) | host core |
|---|---|---|---|
| no-mesh | 1.6 | 3.3 (3.0) | 8.0 (9.5) |
| istio | 17.6 | 46.6 (41.7) | 14.0 (14.0) |
| linkerd | 7.2 | 17.8 (21.3) | 12.4 (12.9) |
| ambient | 15.1 | 37.0 (32.1) | 13.3 (13.5) |
| cilium | 4.6 | 11.7 (13.9) | 11.1 (11.7) |
| dpumesh | 4.4 | 7.1 (6.8) | 7.8 (9.4) |

Figure 9의 곡선(최대 부하까지)은 돌리지 않았다.

## 주의할 점

- **논문 §6.1은 모든 mesh에서 workload 인가를 켰다고 적지만, Figure 9와 10의 데이터는 인가 없이 L7 경로만 켠 것이다.** 이 스크립트도 그렇다.
- 논문의 데이터는 thin LTO로 빌드한 proxy로 쟀다. 여기서는 fat이다.
- **OB의 host CPU가 모든 구성에서 논문보다 2.5–3 core 작다.** 이 클러스터는 논문 때와 두 가지가 다르다. Kubernetes control plane이 다른 host에 있고,
  Pod network가 flannel이 아니라 Cilium이다. 각각의 몫은 재지 않았다.
- **ambient의 waypoint:** 이 노드에 두고, CPU 제한(Istio 기본값은 core 2개)을 풀고, OB는 2개, HR은 4개를 쓴다. 논문도 그렇다.
  하나만 두고 제한을 풀지 않으면 OB의 p50이 54 ms, HR이 191 ms였다.
- **HR의 `geo`에 lock을 넣었다**(`build/hr-geo-lock.patch`). 넣지 않으면 부하를 받자마자 죽을 때가 있다. 논문의 데이터와 위의 표에는 없던 것이다.
  넣은 뒤 한 번씩 돌린 값은 DPUMesh 4.5 / 7.9 ms, no-mesh 1.6 / 3.8 ms로 비슷했다. 다른 사람의 시험과 겹친 때라 참고만 한다.
- **DPUMesh로 HR을 띄운 13번 가운데 한 번은 frontend 하나의 요청이 모두 실패했다(32,754개, 16.6 %).** host process 19개 가운데 하나가
  DPU와 session을 맺지 못했다. DPU의 log에 `Got message from an unknown peer address`가 105번 있었다. 고치지 않았다.
- wrk2는 어느 구성에서나 시작할 때 timeout을 1,000개쯤 적는다. 실패한 요청에는 넣지 않았다.
