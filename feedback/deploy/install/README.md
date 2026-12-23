# 설치와 실행

기준: main `6b1f440`. After는 2026-10에 정한 계획을 지금 구조에 맞춘 것이고 구현하지 않았다.

## 1. 현재 구조의 문제점

- 관리자가 8단계를 노드마다 손으로 해야 한다.
- 프로그램을 터미널에서 실행한다. 재부팅하거나 프로그램이 죽으면 다시 실행해야 한다.
- DPU가 Kubernetes 노드가 아니다. 그래서 proxy의 Linkerd 주소, token, 경로를 직접 넣어야 한다.

## 2. before/after

```
Before   관리자 ─ 손으로 ─→ controller, DRA driver, proxy (노드마다)

After    관리자 ─ helm install 한 번 ─→ Kubernetes
                                         ├─ controller     클러스터에 하나
                                         ├─ DRA driver     host마다
                                         └─ proxy          DPU마다
```

| 항목 | Before | After |
|---|---|---|
| DPU | 클러스터 밖 | Kubernetes 노드 |
| controller | 터미널에서 실행 | Deployment |
| DRA driver | host마다 터미널에서 실행 | DaemonSet |
| proxy, 정보를 받아 오는 프로그램, IPsec 프로그램 | DPU마다 터미널에서 실행 | DaemonSet 하나 |
| Linkerd 연결 정보 | 직접 입력 | chart가 채움 |
| Kubernetes token | 24시간마다 새로 만듦 | Kubernetes가 갱신 |
| SF 생성 | DPU를 켤 때마다 직접 | DPU의 systemd 서비스 |
| 펌웨어 설정, DPU를 노드로 추가 | 직접 | 직접 (노드마다 한 번) |

### 개선 가능 이유

괄호는 해당 설계 변경이 들어간 때다.

- controller, DRA driver: Pod 안에서 받는 token을 이미 읽을 수 있다.
- host: SF를 DRA로 나눠 주면서 host에는 driver 하나만 있으면 된다(2026-12).
- proxy: 예전 저장소에 DPU용 Helm chart가 있고, jet2의 DPU에서 Pod로 돌려 보았다(2026-10).

## 3. 구현 방법

1. controller, driver, proxy의 이미지를 만든다.
2. controller와 driver를 먼저 Pod로 옮긴다. DPU는 그대로 두어도 된다.
3. DPU를 노드로 추가하고 proxy를 DaemonSet으로 옮긴다. 예전 저장소(`DPUmesh`)의 `packaging/helm`에서 시작한다.
4. Helm chart 하나로 묶는다.

## 4. 구현 시 주의할 점

- 순서가 있다. SF → IPsec 프로그램 → proxy. proxy와 driver는 SF를 시작할 때 한 번만 읽는다.
- proxy가 재시작하면 연결된 앱도 모두 재시작한다. 자동 업데이트를 끄고 노드를 하나씩 바꾼다.
- host 라이브러리와 proxy는 프로토콜 버전이 같아야 한다. 다르면 연결되지 않는다.
- DPU 노드에 일반 Pod가 올라가지 않게 막는다.
- kubelet이 DPU의 Arm 코어를 쓴다. 얼마나 쓰는지는 측정하지 않았다.
