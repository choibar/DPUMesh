# Native API

기준: main `6b1f440`. After는 아직 구현하지 않았다.

## 1. 현재 구조의 문제점

socket에 익숙한 사람이 쓰기에 직관적이지 않다.

- channel을 만들어 여러 호출에 넘겨야 한다. channel은 프로세스에 하나뿐이다.
- client도 channel fd를 poll하고 `dmesh_accept`를 불러야 한다.
- 연결은 최대 15초, 종료는 최대 5초 기다린다.
- 서버 포트를 환경 변수로만 정한다.
- half close와 전송 예약 취소가 없다.
- 쓰지 않는 `dmesh_flush`와 구조체 필드가 남아 있다.

## 2. before/after

| 용도 | Before | After |
|---|---|---|
| 시작 / 끝 | `dmesh_create_channel` / `dmesh_destroy_channel` | `dmesh_init()` / `dmesh_cleanup()` |
| 서버 열기 | 환경 변수, `dmesh_channel_fd(ch)` | `dmesh_listen(port)` |
| 연결 받기 | `dmesh_accept(ch)` | `dmesh_accept()`, 서버만 부름 |
| 연결 | `dmesh_create_qp(ch, target)` | `dmesh_connect(target)`, 기다리지 않음 |
| 연결의 fd | `dmesh_qp_fd(qp)` | `dmesh_fd(s)` |
| half close | 없음 | `dmesh_shutdown(s)` |
| 종료 | `dmesh_destroy_qp(qp)` | `dmesh_close(s)`, 기다리지 않음 |
| 즉시 종료 | `dmesh_abort_qp(qp)` | `dmesh_abort(s)` |
| 전송 예약 | `dmesh_alloc(qp, len)` | `dmesh_reserve(s, len)` |
| 전송 | `dmesh_post_send(qp, buf, len)` | `dmesh_commit(s, len)`, 0이면 예약 취소 |
| 다시 제출 | `dmesh_flush(qp)` | 없음 |
| 이벤트 받기 | `dmesh_poll_qp(qp, events, max)` | `dmesh_poll(s, events, max)` |
| 버퍼 반납 | `dmesh_release_rx_buffer(ch, event)` | `dmesh_release(s, events, n)` |
| 최대 전송 크기 | `dmesh_post_max(ch)` | `dmesh_post_max()` |
| DPU 요청에 답하기 | `dmesh_spare_ready`, `dmesh_scale_ack` | 그대로 |

### 개선 가능 이유

괄호는 해당 설계 변경이 들어간 때다.

- channel 핸들: channel에 묶이던 EQ가 없어졌다(2026-10).
- 연결: 기다리지 않는 함수가 서버 쪽에 생겼다(2026-10).
- 종료: `SHUTDOWN`이 보낸 개수를 알려 준다(2026-11).
- client의 poll: 연결마다 fd가 생겼다(2026-10).
- `dmesh_listen`: `LISTEN`이 세션을 여는 것과 별개의 메시지가 됐다(2026-10).
- half close: 내부 함수가 생겼다(2026-11).
- `dmesh_commit`: 예약은 연결마다 하나뿐이다.
- `dmesh_flush`: 데이터를 모아 두지 않게 됐다(2026-11).

## 3. 구현 방법

- 연결: 서버 쪽에서 쓰는 `channel_flow_open_start/finish`를 client에도 쓴다. 완료는 `TX_READY`, 실패는 `TX_ERROR`로 알린다.
- 종료: `SHUTDOWN`을 바로 보내고, `CLOSE`는 복사가 끝난 뒤 라이브러리가 보낸다.
- client: `dmesh_poll`이 세션 일도 한다. 연결은 이미 200 ms마다 깨어난다(`BACKSTOP_NS`).
- 서버: `LISTEN`을 `dmesh_listen`에서 보내고 `DPUMESH_SERVICE`는 없앤다.
- Go와 C++ adapter, preload, 예제, bench, 테스트를 함께 고친다.

## 4. 구현 시 주의할 점

- 이벤트는 유지한다. 받는 thread와 보내는 thread가 다를 때 `TX_READY`가 필요하다.
- 복사가 끝나기 전에 `CLOSE`를 보내면 남은 데이터를 잃는다.
- 프로세스가 끝나기 전에 `dmesh_cleanup`을 불러야 남은 데이터가 전달된다.
- client는 세션 끊김을 최대 200 ms 늦게 알 수 있다.
- `bench/grpc/run.py`처럼 `DPUMESH_SERVICE`에 자기 IP가 아닌 주소를 쓰는 곳은 따로 고쳐야 한다.
- 다음은 이 변경으로 해결되지 않는다.
  - 서버는 누가 연결했는지 알 수 없다.
  - MySQL처럼 서버가 먼저 데이터를 보내는 프로토콜은 쓸 수 없다.
  - 작은 메시지를 연속으로 보내면 느리다.
