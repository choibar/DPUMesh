# gRPC 공통 C++ 층

기준: main `6b1f440`. After는 아직 구현하지 않았다.

## 1. 현재 구조의 문제점

- Node.js와 Java는 데이터를 받을 때 thread를 하나 더 거친다.
- 연결을 열거나 닫는 동안 같은 thread의 다른 연결이 모두 멈춘다. 최대 15초, 5초다.
- Node.js와 Java는 보낼 때 복사를 한 번 더 한다.

## 2. before/after

| 항목 | Before | After |
|---|---|---|
| Node.js | 공통 층을 거침 | native API를 직접 씀 |
| C++, Python, Java, .NET | 공통 층을 거침 | 그대로 |
| 연결 열기와 닫기 | thread가 기다림 | 기다리지 않음 |
| Node.js, Java의 전송 | 모아서 복사한 뒤 다시 복사 | 전송 메모리에 바로 복사 |

### 개선 가능 이유

괄호는 해당 설계 변경이 들어간 때다.

- Node.js: 연결마다 fd가 생겨 Node.js의 이벤트 루프가 직접 기다릴 수 있다(2026-10).
- 연결 열기와 닫기: native API를 고치면 해결된다.
- 전송: 바로 복사하는 함수(`dms_stream_post`)가 이미 있다. 지금은 Python만 쓴다.

## 3. 구현 방법

- Node.js: addon이 연결의 fd를 libuv의 `uv_poll`로 기다리고, JS thread에서 `dmesh_poll`을 부른다. 보낼 때는 `dmesh_reserve`로 받은 메모리에 조각을 차례로 복사한다.
- 연결 열기와 닫기: `DialOnOwner`와 `DestroyClosingQps`가 기다리지 않는 [native API](../native-api/README.md)를 쓴다.
- Java: `gather()`로 모으지 않고 `dms_stream_post`로 바로 복사한다.

## 4. 구현 시 주의할 점

- native API 변경이 먼저 필요하다.
- Node.js는 버퍼 반납, `TX_READY` 처리 같은 규칙을 직접 지켜야 한다. 공통 층은 이것을 한 곳에 모으려고 만들었다.
- Node.js는 JS thread가 바쁘면 수신도 늦어진다.
- 효과는 측정하지 않았다. 요청을 하나씩 보낼 때 서버별 p50은 Go 622, C++ 735, Node.js 952, Java 956 µs였다(2026-10, 예전 전송 방식).
- Java에서 thread를 없애려면 Netty의 이벤트 루프를 새로 만들어야 할 수 있다. 확인하지 않았다.
- .NET은 TCP에서도 thread를 한 번 거치므로 그대로 둔다. C++와 Python은 공통 층의 thread가 gRPC 처리까지 한다.
- C++는 부하가 크면 공통 층의 thread 하나가 먼저 한계에 닿는다. `DPUMESH_REACTORS`로 늘린다.
