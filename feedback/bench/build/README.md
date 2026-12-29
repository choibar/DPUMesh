# build

| 스크립트 | 만드는 것 |
|---|---|
| `build-host.sh` | host library, Go bench 프로그램, `bench/dma` |
| `build-dpu.sh [fat\|thin\|linkerd]` | DPU의 transport, proxy, mock 서버. `linkerd`는 고치지 않은 Linkerd v2.366.0 |
| `build-apps.sh [hr] [ob]` | 두 앱의 Go 서비스(DPUMesh adapter 포함)와 HR 이미지. OB의 다른 언어 서비스는 OB의 `dpumesh/setup.sh`가 만들고, C++ adapter를 쓴다 |
| `build-load.sh` | 부하를 주는 host에 k6와 wrk2 |

```sh
build/build-host.sh             # PATH에 Go 1.26 이상
build/build-dpu.sh              # 약 25분
build/build-dpu.sh linkerd      # Figure 4, 15의 strawman
```

## 다른 branch로 재는 것

| 측정 | Branch | Checkout (`TREE`) | DPU의 directory (`DPU_DIR`) |
|---|---|---|---|
| fig12b, appa3 | `test/arm-dma-pr` | `~/DPUMesh-armdma` | `dpumesh-armdma` |
| fig12a | `test/strawman-rtt` | `~/DPUMesh-rtt` | `dpumesh-tcp` |
| extra-wake-batch | `test/wake-pr` | `~/DPUMesh-wake` | `dpumesh-wake` |
| extra-desc-event | `test/desc-event` | `~/DPUMesh-descev` | `dpumesh-descev` |

```sh
git worktree add ~/DPUMesh-armdma origin/test/arm-dma-pr && git -C ~/DPUMesh-armdma submodule update --init
TREE=~/DPUMesh-armdma build/build-host.sh
TREE=~/DPUMesh-armdma DPU_DIR=dpumesh-armdma build/build-dpu.sh
```

branch나 거기 고정된 proxy commit이 GitHub에 없으면 그 측정은 jet2의 checkout에서만 된다. mock 서버는 네 branch 모두 `dpumesh-bench`의 것을 쓴다. 그래서 `build/build-dpu.sh`를 먼저 한다.

## Build option

| 무엇 | 값 |
|---|---|
| proxy | `--release`, **fat LTO, codegen-units 1**, `target-cpu=native`, `--cfg tokio_unstable` |
| proxy 환경 | `CARGO_INCREMENTAL=0`, `JEMALLOC_SYS_WITH_LG_PAGE=16` |
| 고치지 않은 Linkerd | 그 release의 profile 그대로: fat LTO, codegen-units는 안 정함 |
| DPU transport, `bench/dma` | meson `--buildtype=release` (-O3) |
| host library | `Makefile` 기본: `-O2 -g -fno-plt -fno-semantic-interposition` |
| Go | `go build -a` |
| C++ adapter (`build/grpc`) | CMake `Release`: `-O3 -DNDEBUG`, 만드는 법은 [`integrations/grpc/cpp`](../../../integrations/grpc/cpp) |

`build-dpu.sh`는 컴파일러가 실제로 받은 옵션을 DPU의 `<DPU_DIR>/build-info/BUILD`에 적고, 요청과 다르면 실패한다.

## 주의할 점

- **`cargo build --release`만 쓰면 thin LTO, codegen-units 16이다.** `deploy/scripts/build-proxy.sh`와 여기 스크립트는 fat, 1로 바꾼다. fat이 Figure 14a에서 약 10 % 빨랐다
  (정적 20,676 → 22,682, 동적 68,113 → 76,289 RPS, 각각 한 번).
- `cargo rustc … -- -C lto=thin`처럼 끝에 붙인 옵션은 `--profile perf`도 덮어쓴다.
- meson의 기본은 `debugoptimized`(-O2)다. `buildtype`을 꼭 준다.
- 논문의 Figure 9, 10은 thin 빌드로 쟀다. Figure 14a, 15는 어떤 옵션으로 빌드했는지 기록을 찾지 못했다.
