# Linkerd control plane 연결: 확인 (2026-11-10)

DPU proxy가 클러스터의 정책을 받는 방식은 [`design/LINKERD.md`](../../design/LINKERD.md)에 있다.

2026-11-10–11, Linkerd edge-26.8.4, DPU worker 15개, 250 req/s. 구성마다 정책이 control plane과
proxy metric 양쪽에 보이는지 읽고, 요청 실패가 없는지 봤다.

| 정책 | 확인한 것 |
|---|---|
| authorization (`Server` + route `AuthorizationPolicy` + `MeshTLSAuthentication`) | 허용 identity를 다른 것으로 바꾸면 18건 중 18건 거부, 되돌리면 0건 |
| local rate limit | currency에 1 req/s를 걸면 30건 중 30건 거절, 되돌리면 0건 |
| HTTPRoute regex, regex 50개, header 추가, 90/10 split | route가 Accepted이고 proxy가 그 route로 요청을 처리 |
| retry + timeout, circuit breaking | Service annotation이 outbound 정책에 반영 |
| access log | 요청마다 한 줄 (30 s에 약 76,000줄) |
| tracing 1% | collector로 보낸 export 호출이 성공 |
| 전부 함께 | 위가 모두 성립하고 실패 0 |
