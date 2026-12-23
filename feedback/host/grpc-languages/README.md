# gRPC 언어별 지원

기준: main `6b1f440`. After는 아직 구현하지 않았다.

## 1. 현재 구조의 문제점

- Node.js는 서버만 된다.
- Python의 `grpc.aio`는 서버와 client 모두 안 된다.
- DPU가 연결을 늘려 달라고 요청하면(`SCALE`) Go만 늘린다. 다른 언어는 연결 하나를 DPU 코어 하나가 처리하는 한계를 넘을 수 없다.

## 2. before/after

| 항목 | Before | After |
|---|---|---|
| Go, C++, Java, .NET, Python(동기) | 서버, client | 그대로 |
| Node.js | 서버 | 서버, client |
| Python `grpc.aio` | 없음 | 서버, client |
| 연결 늘리기(`SCALE`) | Go | Go, Java, .NET, Node.js |

### 개선 가능 이유

괄호는 해당 설계 변경이 들어간 때다.

- Node.js: grpc-js의 내부 함수 `tcpConnect`를 바꿔 끼울 수 있다.
- `grpc.aio`: 동기 API와 같은 C 함수와 `Server`를 쓴다.
- 연결 늘리기: 다른 언어의 adapter를 만든 뒤에 생긴 기능이다(2026-10). Java, .NET, Node.js도 Go처럼 resolver를 직접 넣을 수 있다.

## 3. 구현 방법

- Node.js client: `Http2SubchannelConnector.prototype.tcpConnect`를 바꿔, DPUMesh로 표시한 channel이면 이미 있는 `connect()`를 부른다. 표시는 channel option으로 한다. grpc-js가 부르는 `setNoDelay`는 빈 함수로 추가한다.
- `grpc.aio` client: 동기 API처럼 `dpumesh:`로 시작하는 주소면 `dpumesh_channel_create`를 부른다.
- `grpc.aio` 서버: `AioServer`에 `add_dpumesh_listener`와 `serve_dpumesh`를 추가한다.
- 연결 늘리기: resolver가 같은 서비스를 요청받은 개수만큼 서로 다른 주소로 알려 주고, `round_robin`으로 요청을 나눈다. Go의 `dmeshgrpc/resolver.go`와 같은 방법이다.
- 연결 늘리기: 공통 C++ 층이 `SCALE`을 각 언어에 전달하고, 언어가 준 답을 DPU에 보내야 한다. 지금은 받아서 버린다.

## 4. 구현 시 주의할 점

- `tcpConnect`는 공개 API가 아니다. grpc-js 1.14.4에서 확인했고, 버전이 바뀌면 깨질 수 있다. 함수가 없으면 오류를 내야 한다.
- `tcpConnect`를 바꾸면 프로세스의 모든 gRPC channel에 적용된다. OpenTelemetry처럼 mesh가 아닌 연결은 TCP로 남겨야 한다.
- `grpc.aio` 서버는 종료할 때 동기 서버의 `shutdown`을 거치지 않는다. `dpumesh_server_stop`을 따로 불러야 한다.
- C++와 Python은 resolver를 넣는 공개 방법이 없어 연결을 늘릴 방법을 아직 모른다. 그동안은 `dmesh_scale_ack`에 0을 넣어 거절한다. 답하지 않으면 DPU가 1초마다 다시 보낸다.
- 연결 늘리기는 기본으로 꺼져 있다(`DMESH_AUTOSCALE`).
- Node.js client는 DPU 없이만 시험했다. `grpc.aio`와 다른 언어의 연결 늘리기는 시험하지 않았다.
