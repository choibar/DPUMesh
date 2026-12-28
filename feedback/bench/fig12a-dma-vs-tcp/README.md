# fig12a-dma-vs-tcp

메시지 크기별 echo 왕복 지연. Pod와 proxy 사이만 다르고(DMA 또는 TCP) proxy 바이너리는 같다. 연결 하나, 한 번에 호출 하나.

| 스크립트 | 경우 |
|---|---|
| `run-dma.sh` | DPUMesh |
| `run-tcp.sh` | 같은 proxy를 TCP로 |

```sh
TREE=~/DPUMesh-rtt DPU_DIR=dpumesh-tcp build/build-dpu.sh     # branch test/strawman-rtt
TREE=~/DPUMesh-rtt build/build-host.sh
SIZES="64 65536" fig12a-dma-vs-tcp/run-dma.sh                 # 기본은 64 B–256 KiB
```

- **Proxy:** worker 하나(CPU 1), `DMESH_BUSY_POLL=1 DMESH_DPA_MUX=64`, TCP는 `DMESH_TCP_LISTEN`. mock 서버는 `dpumesh-bench`의 것
- **측정:** 크기마다 새 클라이언트, 준비 3초 + 8초

## 확인 (2026-12-28, 한 번)

| p50 | 논문의 data | 이번 |
|---|---|---|
| DMA, 64 B → 256 KiB | 361 → 1,997 µs | 323 → 2,027 µs |
| TCP, 64 B → 256 KiB | 926 → 5,237 µs | 904 → 5,291 µs |
| TCP ÷ DMA | 2.2–2.8배 | 1.9–2.8배 |
