# key와 인증서

기준: main `6b1f440`. After는 IPsec key 교체를 빼고 구현하였다. `deploy/install.sh`가 설치한다.

## 1. 현재 구조의 문제점

- 인증서는 스크립트로 만든 시험용이고 30일이면 끝난다. 바꾸려면 프로그램을 재시작해야 한다.
- host와 DPU가 같은 인증서를 쓴다. host가 뚫리면 DPU 대신 가짜 노드 key를 등록해, 다른 노드에게 이 DPU인 척할 수 있다.
- CA key와 controller의 서명 key가 host에 파일로 있다. 새면 Pod 신원을 꾸밀 수 있다.
- 노드 사이의 IPsec key를 바꾸지 않는다. key 하나로 셀 수 있는 패킷은 약 43억 개이고, 초당 100만 개면 약 72분이다.

## 2. before/after

누가 무엇으로 자신을 증명하는지 그리면 After는 이렇다.

```
     host                             DPU A                         DPU B
┌────────────┐                   ┌──────────────┐              ┌──────────────┐
│ DRA driver │──── host cert ───→│              │              │              │
└────────────┘                   │              │              │              │
                                 │    proxy     │←─ node key ─→│    proxy     │
┌────────────┐                   │              │              │              │
│    Pod     │─────── SF ───────→│              │              │              │
└────────────┘                   └───────┬──────┘              └───────┬──────┘
                                         │ DPU cert                    │ DPU cert
                                         ▼                             ▼
                                 ┌────────────────────────────────────────────┐
                                 │                 controller                 │
                                 │            CA key, signing key             │
                                 └────────────────────────────────────────────┘
```

- `host cert`, `DPU cert`: controller가 발급한 인증서. 지금은 둘이 같은 파일이다.
- `node key`: DPU가 만든 key. controller가 알려 준 key와 같은지 비교한다.
- `SF`: 어느 SF로 왔는지로 Pod를 구분한다.

| 항목 | Before | After |
|---|---|---|
| 인증서 발급 | 스크립트 | controller. 만료 전에 자동 갱신 |
| host driver → DPU | 노드 인증서 | host용 인증서 |
| DPU → controller | 노드 인증서 (host와 같은 파일) | DPU용 인증서. host용은 거절 |
| DPU ↔ DPU | 노드 key를 비교 | 그대로 |
| Pod → DPU | SF로 구분 | 그대로 |
| 노드 key | 직접 만듦 | DPU가 만들고 밖으로 내보내지 않음 |
| CA key, 서명 key | host의 파일 | controller만 읽는 Kubernetes Secret |
| IPsec key | 바꾸지 않음 | 패킷 한계 전에 바꿈 |

### 개선 가능 이유

괄호는 해당 설계 변경이 들어간 때다.

- 인증서 분리: SF로 Pod를 구분하면서 DPU가 controller에 직접 연결한다(2026-12).
- controller의 발급: Kubernetes token에 노드 이름이 들어 있다. Kubernetes 1.32부터 정식 기능이다.
- IPsec key: Pod 쌍마다 연결하는 방식에는 교체 코드가 이미 있다(2026-09). 꺼져 있을 뿐이다.

## 3. 구현 방법

인증서는 이 순서로 받는다.

```
driver / DPU                       controller                    Kubernetes
      │                                 │                             │
      │  1. public key + token          │                             │
      ├────────────────────────────────→│                             │
      │                                 │  2. check the token         │
      │                                 ├────────────────────────────→│
      │                                 │  3. program and node        │
      │                                 │←────────────────────────────┤
      │  4. certificate, 24 h           │                             │
      │←────────────────────────────────┤                             │
```

- 1번을 보내기 전에, 미리 받은 CA 인증서로 진짜 controller인지 확인한다.
- 개인 key는 보내지 않는다. 그래서 4번의 인증서를 가로채도 쓸 수 없다.

구현할 것은 다음과 같다.

- controller에 발급 기능을 넣는다. Linkerd처럼 token과 인증서 요청을 받고, Kubernetes에 token을 확인한 뒤 발급한다.
- token은 controller 전용으로 만들고 수명을 짧게 한다.
- 인증서 이름에 노드와 host/DPU 구분을 넣고, 받는 쪽이 둘 다 확인한다.
- driver와 DPU의 프로그램이 갱신된 인증서를 다시 읽게 한다.
- controller가 등록된 노드 key를 저장한다. 지금은 메모리에만 있어서 재시작하면 잠시 잘못된 key를 알린다.
- IPsec key: Pod 쌍 방식은 `rekey_ns`에 값을 넣는다. 노드끼리 연결을 같이 쓰는 방식(`node-h2`)은 교체 코드를 새로 만든다.

## 4. 구현 시 주의할 점

- DPU가 Kubernetes 노드여야 한다. [install](../install/README.md)을 먼저 구현한다.
- host의 root까지 막으려면 BlueField의 Zero Trust 모드가 필요하다. 이 모드에서는 지금 host와 DPU가 쓰는 주소(`192.168.100.x`)를 쓸 수 없다.
- 서명 key를 바꿀 때는 새 공개키를 모든 DPU에 먼저 넣는다.
- IPsec 프로그램은 재시작 전까지 key를 4096개만 넣을 수 있다. 한 번 바꿀 때 2개를 쓴다.
- 통신 중에 IPsec key를 바꾸는 것과, 패킷 한계를 넘으면 어떻게 되는지는 장비에서 시험하지 않았다.
- SF 없는 방식은 host가 DPU 대신 등록하므로 이 설계로 보호되지 않는다.
