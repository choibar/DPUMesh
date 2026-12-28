# tab1-arm-vs-x86

같은 프로그램을 core 하나에서 돌려 Arm(DPU)과 x86(host)을 비교한다.

| 스크립트 | 프로그램 |
|---|---|
| `build.sh` | 먼저 한 번. 네 프로그램을 x86과 Arm으로 만든다 (Rust 1.78 이상, Go 1.26 이상) |
| `run-prefix-match.sh` | 경로 prefix 찾기 |
| `run-hpack.sh` | HPACK 풀고 다시 묶기 |
| `run-http2.sh` | 메모리 안의 HTTP/2 클라이언트와 서버 (hyper) |
| `run-l7-proxy.sh` | Linkerd proxy(edge-26.8.4 release 바이너리)를 지나는 64 B echo |

- **Build:** C는 `-O3`, Rust는 `--release`(`legacy/hpack-h2-bench`의 profile), Linkerd는 공식 이미지의 바이너리 그대로
- **배포:** 둘 다 CPU 1. proxy는 network namespace 안에서 loopback으로만 통신한다

## 확인 (2026-12-28, 한 번)

| | x86 | Arm | Arm / x86 | 논문 |
|---|---|---|---|---|
| prefix 찾기 | 6.09M /s | 5.54M /s | 0.91 | 0.92 |
| HPACK | 1,978 ns | 2,320 ns | 0.85 | 0.81 |
| HTTP/2 | 89.9K /s | 54.6K /s | 0.61 | 0.66 |
| L7 proxy | 36.5K RPS | 14.6K RPS | 0.40 | 0.45 |

## 주의할 점

- host의 core clock은 2.3 GHz로 고정한다(`common/host.sh`). turbo를 켜면 비율이 달라진다.
