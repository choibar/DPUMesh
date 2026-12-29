# fig

## `fig_rtt_size` (png, pdf)

묻는 것: host–DPU 전송만 TCP/IP로 바꾸면 gRPC 호출 하나의 RTT가 메시지 크기마다 얼마나 늘어나나.

- (a) p50, (b) p99. x는 요청과 응답의 크기(64 B – 256 KiB, 2배 간격, log2 축), y는 RTT(ms, 선형, 0부터).
- 선 두 개: Strawman: optimized proxy (TCP/IP), DPUMesh: optimized transport (DMA). 색은 `strawman-cores`의 두 구성과 같다.
- 점 하나는 크기 하나의 측정 하나(호출 1,519–22,451개)다. 모든 점에서 실패한 호출은 0이다.
- 값: `../raw/fig_rtt_size.csv`.
- 일부러 뺀 것: no sidecar(재지 않음), 구간별 분해(재지 않음), DPU CPU(DMA worker가 busy-poll이라 비교할 수 없음).
