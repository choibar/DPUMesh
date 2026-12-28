# extra-desc-event

DPU → host로 온 것을 host에 알리는 두 방법. DPUMesh는 descriptor를 ring에 쓰고 sync event로 깨운다.
다른 쪽은 descriptor마다 sync event를 하나씩 쓰고, 그 값에 descriptor를 담는다. 64 B echo, 연결 하나, 쉬지 않는 worker 하나(Arm core 하나).

| 스크립트 | 경우 |
|---|---|
| `run-dpumesh.sh` | ring과 sync event |
| `run-event-per-descriptor.sh` | descriptor마다 event |

```sh
TREE=~/DPUMesh-descev DPU_DIR=dpumesh-descev PARTS="crates transport proxy" build/build-dpu.sh   # branch test/desc-event
TREE=~/DPUMesh-descev build/build-host.sh
RATES="1000 8000" extra-desc-event/run-dpumesh.sh
```

## 확인 (2026-12-28, 한 번)

p50 / p99 (ms):

| RPS | ring과 sync event | descriptor마다 event |
|---|---|---|
| 1,000 | 0.96 / **197** | 0.99 / 1.64 |
| 4,000 | 0.69 / 1.15 | 0.67 / 1.11 |
| 8,000 | 1.29 / 1.78 | 1.40 / 1.82 |
| 12,000 | 1.96 / 3.29 | 2.02 / 2.62 |
| 16,000 | 2.90 / 3.82 | 2.95 / 3.78 |
| 20,000 | 4.78 / 6.11 | 5.14 / 7.14 |

1,000 RPS의 197 ms는 한 번 나온 값이고, 원인은 보지 않았다.

## 주의할 점

- **event 쪽은 클라이언트가 끝날 때 죽는다.** 이 branch의 host library(`dmesh_destroy_channel`)에서 난다. 결과가 나온 뒤라 측정에는 영향이 없어서, 스크립트는 결과가 있으면 넘어간다. 고치지 않았다.
