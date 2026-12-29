# LD_PRELOAD

기준: main `6b1f440`. After는 아직 구현하지 않았다.

## 1. 현재 구조의 문제점

- 연결 하나를 닫는 동안 다른 연결의 수신도 최대 5초 멈춘다.
- nonblocking `connect`도 최대 15초 기다린다.
- DPU와의 세션이 없으면 mesh가 아닌 TCP 연결도 거부된다.
- 앱이 `epoll`로 기다리면 데이터가 올 때마다 라이브러리의 thread를 거쳐 깨어난다.

## 2. before/after

| 항목 | Before | After |
|---|---|---|
| `close` | thread가 끝날 때까지 기다림 | 기다리지 않음 |
| nonblocking `connect` | 기다린 뒤 0 반환 | 바로 `EINPROGRESS` 반환, 연결되면 쓰기 가능 |
| mesh가 아닌 TCP | 세션이 있어야 연결됨 | 세션과 관계없이 연결됨 |
| 앱을 깨우는 길 | 연결의 fd → thread → 앱의 fd | 그대로. 4번 참고 |

### 개선 가능 이유

괄호는 해당 설계 변경이 들어간 때다.

- `close`, `connect`: native API가 기다리게 되면서 생긴 문제다(`close` 2026-08, `connect` 2026-09). native API를 고치면 해결된다.
- mesh가 아닌 TCP: mesh 대상인지 DPU가 아니라 라이브러리가 판단하게 됐다(2026-09).
- 앱을 깨우는 길: 연결마다 fd가 생겼다(2026-10). 다만 `epoll`을 가로채야 한다.

## 3. 구현 방법

- `close`: [native API](../native-api/README.md)의 기다리지 않는 `dmesh_close`를 쓴다.
- `connect`: 바로 반환하고 앱의 fd를 쓰기 불가능으로 둔다(`block_sends`). `TX_READY`가 오면 쓰기 가능으로 바꾼다.
- `connect` 실패: `getsockopt(SO_ERROR)`로 이유를 돌려준다.
- mesh가 아닌 TCP: `connect`에서 `dmesh_target_member`를 `ensure_channel_for_connect`보다 먼저 부른다.

## 4. 구현 시 주의할 점

- native API 변경이 먼저 필요하다.
- mesh 대상인데 세션이 없거나 DNS가 실패하면 지금처럼 거부한다. TCP로 돌아가면 정책을 우회한다.
- 첫 `connect`는 세션을 여는 동안 여전히 기다린다.
- 지금은 thread를 없앨 수 없다. `epoll/poll/select`를 가로채지 않으므로 누군가 앱의 fd를 깨워야 한다.
- `epoll/poll/select`를 가로채면 맞춰야 할 동작이 많다. thread의 비용을 먼저 재고 정한다.
- 다음은 이 변경으로 해결되지 않는다.
  - Go 프로그램에는 쓸 수 없다.
  - `fork`한 자식은 물려받은 연결을 쓸 수 없다.
