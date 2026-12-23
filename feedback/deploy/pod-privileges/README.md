# Pod 권한

기준: main `6b1f440`. After는 제안이고 구현하지 않았다. Pod마다 자기 SF를 직접 여는 구조를 전제로 한다.

## 1. 현재 구조의 문제점

- Pod 하나가 DMA 엔진을 많이 쓰면 다른 Pod의 DMA가 느려진다. 처리량이 26.1에서 1.0 GB/s로 떨어졌다(2026-10, PF에서 측정). SF를 나눠도 DMA 엔진은 모두 함께 쓴다.
- worker마다 연결 자리 64개를 모든 Pod가 나눠 쓴다. Pod 하나가 32개까지 쓰므로, worker가 하나면 Pod 둘로 다 찬다.
- 메모리를 고정하려고 Pod마다 `IPC_LOCK` 권한을 준다.

다른 Pod의 SF를 열거나, 다른 Pod의 주소로 서버를 열거나, IP를 속이는 것은 이미 막힌다.

## 2. before/after

```
Pod A ─── SF A ───┐
                  ├───→ DMA engine ←─── DPU proxy
Pod B ─── SF B ───┘

Before   Pod와 DPU proxy가 모두 DMA를 쓸 수 있다
After    DPU proxy만 쓴다
```

| 항목 | Before | After |
|---|---|---|
| SF의 DMA 기능 | 켜져 있음 | 끔 (가능한지 시험해야 함) |
| 연결 자리 | Pod마다 32개까지, 전체 제한만 있음 | Pod마다 상한을 둠 |
| `IPC_LOCK` | Pod마다 줌 | 주지 않음. 노드 설정으로 대신함 |

### 개선 가능 이유

- DMA: host 라이브러리는 DMA를 직접 걸지 않는다. 복사는 모두 DPU가 시작한다.
- DMA 끄기: DOCA 3.5에 다른 SF의 하드웨어 기능을 바꾸는 API가 생겼다.
- 연결 자리: DPU가 SF로 Pod를 구분하므로 Pod마다 셀 수 있다.
- `IPC_LOCK`: 권한이 하나도 없는 Pod로 시험해서 동작했다.

## 3. 구현 방법

- DMA: 확실한 해결책은 아직 없다. 순서대로 해 본다.
  1. SF에서 DMA를 끌 수 있는지 시험한다(`doca_mgmt_raw_hca_cap_modify`). 되면 `create-sfs.sh`에 넣는다.
  2. 안 되면 broker가 Pod 대신 SF를 열고, 앱에는 공유 메모리만 준다.
- 연결 자리: DPU가 연결을 배정할 때 그 Pod의 연결 수를 세고, 상한을 넘으면 거절한다.
- `IPC_LOCK`: 노드의 containerd에 `LimitMEMLOCK=infinity`를 넣는다.

## 4. 구현 시 주의할 점

- DMA 기능은 SF를 켜기 전에만 바꿀 수 있다.
- DMA를 꺼도 DPUMesh가 동작하는지, 다른 방법으로 DMA 엔진을 차지할 수 있는지 함께 시험한다.
- broker는 느리다. 앱을 깨울 때마다 broker를 거쳐서 p50이 18.0에서 25.4 ms, host CPU가 2.45에서 4.51코어로 늘었다(2026-11, Online Boutique 250 req/s).
- DMA를 막기 전까지는 믿을 수 있는 앱만 써야 한다.
