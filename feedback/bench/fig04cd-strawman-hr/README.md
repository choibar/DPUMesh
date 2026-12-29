# fig04cd-strawman-hr

고치지 않은 Linkerd 하나를 노드의 모든 Pod가 같이 쓸 때(per-node strawman), 부하를 Arm core 16개에 나누는 두 방법.
Hotel Reservation, 8,000 RPS.

| 스크립트 | 경우 |
|---|---|
| `run-l4-balancer.sh` | worker가 하나인 proxy 16개. 커널이 새 연결을 차례로 나눠 준다. worker마다 부하를 잰다 (Figure 4c) |
| `run-work-stealing.sh` | proxy 하나. 그 runtime이 task를 core 16개 사이에서 옮긴다. Arm core 사용량을 앞의 것과 견준다 (Figure 4d) |

- **Build:** `build-apps.sh hr`, `build-dpu.sh linkerd` (Linkerd의 release profile: fat LTO)
- **배포:** 서비스 Pod마다 PF1의 SF 하나로 DPU에 간다(TCP). 정책과 discovery는 클러스터의 Linkerd control plane에서

## 확인 (2026-12-28, 한 번)

| | 논문 | 이번 |
|---|---|---|
| L4 balancer: 가장 바쁜 worker의 요청 속도 (평균의) | 2.2배 | 2.7배 |
| L4 balancer: 그 worker의 CPU (평균의) | 1.7배 | 1.6배 |
| L4 balancer: Arm core 합 | 8.9 | 10.2 |
| work stealing: Arm core 합 | 12.9 (+45 %) | 13.2 (**+29 %**) |

지연은 L4 balancer가 p50 10.6 / p99 25.2 ms, work stealing이 10.0 / 20.6 ms였고, 실패한 요청은 없었다.

## 주의할 점

- 어느 worker에 연결이 몰리는지는 돌릴 때마다 다르다. 그래서 배수도 달라진다.
- PF1의 SF 19개 이상이 쉬고 있어야 한다(`deploy/scripts/create-sfs.sh`).
