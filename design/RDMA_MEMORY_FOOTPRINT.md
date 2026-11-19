# 현재 RDMA 경로의 memory footprint

기준: 2026-11-11 working tree (dmesh4/1), 로컬 x86_64/LP64 C 구조체 크기. 기본 경로는
`DPUMESH_PEER_TRANSPORT=rdma-write-imm`, `DMESH_PEER_DPA=1`이다.
실제 소스의 구조체를 포함한 별도 translation unit을 노드 수별로 컴파일해
`sizeof`와 `offsetof`를 확인했다. 장비 실행이나 high-load 측정 결과는 아니다.
아래 byte 수는 구조체와 명시적 할당 크기이며 allocator overhead, page rounding,
SDK 내부 객체와 RSS는 포함하지 않는다. KiB/MiB는 1024 기준이다.

**2026-11-16 native TX 변경:** 아래 수치·구조체 크기는 11월 11일 baseline이다.
현재 peer connection은 별도 2 MiB TX staging 대신 worker 공용 arena chunk를 직접
RDMA source로 사용한다. Arena는 worker의 첫 TX 수요에 64 MiB를 확보하며
1024개의 64 KiB chunk를 공유한다. Chunk마다 64B headroom을 예약하고 body는
65,472B다. Stream당 2 MiB는 writable 예약과 unacknowledged bytes의 admission
budget이며 별도 payload 할당이 아니다. NIC hold가 남은 chunk는 ACK/connection 종료와
독립적으로 유지한다. 기존 QP TX/RX ring 할당과 connection RX 16 MiB는 유지한다.
따라서 아래 connection별 18.125 MiB 식에서는 TX 2 MiB를 빼고 worker arena 및 새
chunk metadata를 별도로 더해야 한다. 기존 고정 구조체 소계는 재측정 전 baseline이다.
공유 ARM/DPA ABI는 명시적 정수 필드와 alignment를 사용하지만, libc 타입
(`pthread_mutex_t` 등)이 포함된 상위 구조체의 정확한 크기는 실제 ARM 빌드에서
추가 확인해야 한다. 따라서 native 통합 소계의 byte 수는 로컬 ABI 기준이다.

## 1. 노드 수에 따른 변화

- `n`: 빌드 설정 `PEER_RDMA_CLUSTER_NODES`. 자신을 포함한다.
- `W`: 실제 ARM worker 수. 현재 기본 상한은 16이다.
- `L = n - 1`: worker당 QP/lane **예약 용량**.
- `Q`: 현재 DPU에 생성되어 유지되는 QP 수. `Q <= W L`.
- `R(x)`: 최소 2, 최대 65,536 범위에서 다음 2의 거듭제곱으로 올림.
- `B = R(2L)`: worker당 QPN hash bucket 수.
- `A64(x)`: 다음 64B 경계로 올림.

QP는 필요할 때 생성한다. 따라서 메타데이터의 예약 용량은 `n`으로, 실제 QP의
ring 및 동적 객체는 `Q`로 계산한다. runtime에서 실제 cluster의 노드 수가 바뀌어도
빌드된 배열 크기가 자동으로 바뀌지는 않는다. `n` 변경에는 ARM/DPA 동시 재빌드와
proxy 재링크가 필요하다.

모든 node의 worker 수가 W로 같고 모든 peer에 연결한 경우, 한 DPU의 QP 수는
`W(n-1)`이므로 **DPU당 O(Wn)**이다.
cluster 전체 QP endpoint 수는 `nW(n-1)`, 양 끝을 하나로 센 RC 연결 수는
`Wn(n-1)/2`이므로 **cluster 전체는 O(Wn²)**이다.

`W=16`, 모든 QP 생성, 기본 2 MiB TX/RX ring 기준:

| n | DPU당 QP `16(n-1)` | RDMA 엔진 메타데이터 | QP TX+RX ring 용량 | IMM HELLO/scratch | DPA Sync HELLO/scratch | worker당 IMM CQ 요청 entries |
|---:|---:|---:|---:|---:|---:|---:|
| 2 | 16 | 3.198 MiB | 64 MiB | 0.002 MiB | 0.125 MiB | 512 |
| 4 | 48 | 3.272 MiB | 192 MiB | 0.006 MiB | 0.375 MiB | 2,048 |
| 8 | 112 | 3.421 MiB | 448 MiB | 0.014 MiB | 0.875 MiB | 4,096 |
| 16 | 240 | 3.721 MiB | 960 MiB | 0.029 MiB | 1.875 MiB | 8,192 |

이 표의 엔진 메타데이터는 다음 절의 범위다. native channel/control/connection 메모리는
§5에 별도로 계산했다. QP ring 열은 backing 용량이며 RSS 실측값은 아니다.

## 2. WRITE_IMM/WRITE+Sync 엔진의 구조체

출처: [공통 설정](../src/transport/peer/peer_config.h),
[ARM/DPA 공유 ABI](../src/transport/peer/peer_write_sync_dpa_shared.h),
[ARM RDMA adapter](../src/transport/peer/peer_write_sync_dpa.c),
[carrier](../src/transport/peer/peer_carrier_write_sync.c).

| 자료구조/할당 | 크기 | 할당 단위 | n에 따른 변화 |
|---|---:|---|---|
| `wsd_request` | 64B | 요청 entry | entry 크기는 고정 |
| control FIFO | `1024 × 64B = 64 KiB` | worker | 고정 |
| DATA FIFO | `1024 × 64B = 64 KiB` | worker | 고정, 모든 QP가 공유 |
| DPA-private pending request pool | `1024 × 64B = 64 KiB` | worker | 고정 |
| `peer_dpa_work` | `A4(2064 + 6L)` B | worker | pool links 고정 + lane별 head/tail/ready |
| `wsd_binding` | 128B | 예약 lane | `128L` B/worker |
| `wsd_status` | 192B | 예약 lane | `192L` B/worker |
| `wsd_fence` | 8B | batch fence | lane당 32개, `256L` B/worker |
| `wsd_lane` | 640B | 예약 lane | `640L` B/worker. binding 사본과 fence 배열 포함 |
| active-lane index | 2B | 예약 lane | `2L` B/worker |
| QPN bucket head | 2B | bucket | `2B` B/worker |
| `wsd_fence_snapshot` | 64B | worker | 고정 |
| `peer_wsd` | `248 + 32L` B | worker | ARM counter cache, QP pointer table 포함 |
| `wsy_conn` | 1,088B | 예약 lane | `wsy_ctx` 안에 미리 예약 |
| `wsy_ctx` | `4096 + 1088L` B | worker | `wsy_conn[L]` 포함 |
| `peer_sync_engine` | 2,968B | worker | 고정 |
| `peer_dpa_owner` | 400B | worker | ARM owner. 내장 thread argument 포함 |
| DPA thread argument 사본 | 184B | worker | DPA에 별도 할당 |
| `peer_wsd_qp` | 192B | 생성 QP | `192Q` B/DPU |
| `peer_sync_native` | 88B | 생성 QP | `88Q` B/DPU |
| `wsd_source` | 40B | 등록 source | 기본 TX ring/scratch 두 개: `80Q` B/DPU |

`wsd_lane`의 640B에 fence 256B와 복사된 binding 128B가 이미 들어 있다.
이를 다시 더하면 중복 계산이다. 마찬가지로 `wsy_conn`은 `wsy_ctx`에 포함된다.
shared binding과 DPA lane 안의 binding은 실제로 별도 사본이므로 각각 계산한다.

두 엔진 aggregate의 정확한 크기는 다음과 같다.

```text
S(L) = sizeof(wsd_shared)
     = 131392 + 320L

D(L,B) = sizeof(wsd_device)
       = 65664 + A64(2064 + 6L) + A64(2L + 2B) + 640L

M_engine(DPU) = W × [D(L,B) + 139288 + 1440L] + 360Q
```

마지막 `360Q`는 생성 QP의 `192 + 88 + 2×40` B다. arena를 별도로 등록하면
등록당 `wsd_source` 40B가 더해지며, 등록하는 payload 메모리 자체가 복제되지는 않는다.

`n=4`, `L=3`, `B=8`일 때:

| aggregate | worker당 크기 |
|---|---:|
| `wsd_device` | 69,760B |
| `wsd_shared` | 132,352B |
| `peer_wsd` | 344B |
| `wsy_ctx` | 7,360B |
| `peer_sync_engine` + owner + DPA argument 사본 | 3,552B |
| 생성 QP 3개의 추가 객체/source records | 1,080B |
| **합계** | **214,448B = 209.422 KiB** |

16 workers 합계는 **3,431,168B = 3.272 MiB**다. 이 중 세 요청 FIFO/pool이
차지하는 부분만 `16 × 192 KiB = 3 MiB`다. 이 고정 부분 때문에 작은 n에서는
노드가 증가해도 엔진 메타데이터 합계가 완만하게 증가한다.

## 3. 전송량에 따라 변하는 ARM 메타데이터

출처: [completion FIFO](../src/transport/peer/peer_write_completion.h),
[source hold 목록](../src/transport/peer/peer_write_completion.h).

| 항목 | entry 크기 | 실제 할당 |
|---|---:|---|
| 논리 DATA 요청 length | 2B | QP별 FIFO capacity `Cq`에 대해 `2Cq` B |
| borrowed source hold | 48B | 실제 hold 수 `Hq`에 대해 `48Hq` B |

```text
M_dynamic = 2 × Σ Cq + 48 × Σ Hq
```

length FIFO는 첫 전송 때 32 entries로 시작하고 필요에 따라 두 배씩 늘어나며,
QP가 살아 있는 동안 줄어들지 않는다. 기본 2 MiB byte window에서는 논리 DATA
최소 wire frame 크기 4B에 의해 최대 524,288개, 즉 length 배열 최대 1 MiB/QP다.
이는 byte window에서 계산한 상한이며 실제 SQ/descriptor admission은 더 먼저 제한할 수 있다.
확장 순간에는 기존 배열과 새 배열이 일시적으로 함께 존재한다.

hold는 arena owner를 보존하며 연속 요청이 같은 owner를 쓰면 합쳐질 수 있다.
따라서 `Hq`는 WRITE 수나 fence 수와 항상 같지 않다. DPA의 batch fence 32개는
고정 용량이고, batching 이전 요청을 추적하는 ARM의 `Cq/Hq`와는 다른 단위다.
노드 수 n만으로 이 동적 부분의 실제 크기를 정할 수는 없다.

## 4. QP data buffer와 NIC queue

생성된 QP마다 현재 WRITE carrier는 다음 공간을 확보한다.

| 항목 | QP당 크기 | DPU 합계 |
|---|---:|---:|
| TX ring backing | 2 MiB | `2Q` MiB |
| RX ring backing | 2 MiB | `2Q` MiB |
| WRITE_WITH_IMM HELLO TX + RX scratch | `64 + 64 = 128B` | `128Q` B |
| ARM-only Sync HELLO TX + RX scratch | `64 + 64 = 128B` | `128Q` B |
| DPA Sync HELLO TX + RX scratch | `4096 + 4096 = 8192B` | `8192Q` B |

ARM/DPA 모두 모드별 HELLO/scratch 크기를 사용한다. 위 scratch 세 행은 대안이며
동시에 더하지 않는다. ARM-only Sync는 HELLO SEND 완료 후 TX 슬롯의 앞 16B를
atomic 결과 16B용으로 재사용한다. 별도 64B 할당은 없다. ARM WRITE_WITH_IMM의
RQ도 첫 HELLO만 64B 버퍼를 사용하고 나머지 알림과 재게시는 zero-SGE로 처리한다.

각 ring은 같은 backing을 두 번 연속 mapping한다. 따라서 두 ring 합계는
**backing 용량 4 MiB/QP, 가상주소 예약 8 MiB/QP**다. 두 mapping을 물리 메모리
두 벌로 더하지 않는다. 현재 arena source를 빌려 보내는 경우에도 TX ring은 생성된다.

NIC queue는 다음 **entry 수**를 요청한다.

| 경로 | worker당 공유 CQ | QP당 SQ | QP당 RQ | 추가 event CQ/worker |
|---|---:|---:|---:|---:|
| WRITE_IMM + DPA | `R(512L)` | 4,096 | 32 | 없음 |
| WRITE+Sync + DPA | `R(256L)` | 4,096 | 1 | async일 때 `R(2L)` |
| SEND + DPA | `R(512L)` | 128 | 128 | 없음 |

큐의 실제 byte 수는 CQE/WQE stride, SDK 내부 객체, HW rounding 등을 확인해야 한다.
프로그램에서 지정한 entry 수에 C의 `sizeof(struct ibv_wc)`를 곱해서 계산할 수는 없다.
아래 식의 `sCQ/sSQ/sRQ`는 실제 queue entry 저장 크기다.

```text
M_NIC_queues(IMM) ≈ W × R(512L) × sCQ
                  + Q × (4096 × sSQ + 32 × sRQ)
```

예를 들어 **CQE=64B, SQ entry=64B, RQ entry=16B라고 가정**하면 n=4/W=16/Q=48에서
CQ 2 MiB, SQ 12 MiB, RQ 24 KiB로 합계 **14.023 MiB**다.
이는 stride를 실측한 값이 아니며 SDK 객체·thread stack·MsgQ 메모리도 포함하지 않는다.

## 5. native 통합 경로에서 별도로 존재하는 메모리

3.272 MiB는 RDMA 엔진 소계다. 전체 native 경로에는 다음 상위 자료구조도 존재한다.
출처: [pair transport](../src/transport/peer/peer_pair_transport.c),
[manager](../src/transport/peer/peer_manager.c),
[association registry](../src/transport/peer/peer_association.c),
[channel](../src/transport/peer/peer_channel.c),
[connection bridge](../src/transport/peer/peer_connection_io.c).

| 자료구조/예약 | 현재 크기 | n과의 관계 |
|---|---:|---|
| `peer_pair_transport` | 591,072B/worker | 고정. 64-entry mailbox 두 개 포함 |
| `pair_conn[L]` | `5464L` B/worker | 예약 lane 수에 비례 |
| `peer_connection_worker` | 817,680B/worker | 고정. channel 256개 및 connection 64개 table 포함 |
| `peer_node` | 132,048B/DPU | 현재 worker 상한 16 기준 고정 |
| `peer_manager` | 25,112B/DPU | 고정 |
| manager의 `pair[256]` | `256 × 72,472 = 18,552,832B` | 기본 limits 기준 고정 |
| `peer_associations` | 104B/DPU | 고정 |
| registry의 `association[256]` | `256 × 27,328 = 6,995,968B` | 기본 limits 기준 고정 |
| `peer_crypto_client` | 65,832B/DPU | IPC client의 고정 큐 포함 |
| TCP control carrier `tcp_ctx` | 28,688B/DPU | 512-slot 연결 table 포함 |
| `peer_tls_ctx` wrapper | 40B/DPU | OpenSSL 내부 객체 제외 |

`peer_connection_worker`에 포함된 `dmesh_peer_table`은 504,264B이고 channel 하나는
1,968B다. 이 둘을 위 소계에 다시 더하지 않는다. n을 줄여도 아직 256-channel,
256-pair, 64-connection, 64-entry mailbox 상수는 자동으로 줄어들지 않는다.

위의 별도 고정 항목과 엔진 소계를 합치면:

```text
M_known_base = M_engine
             + W × (1408752 + 5464L)
             + 25800624
```

n=4/W=16/Q=48에서는 **49.624 MiB**다. SDK·TLS 내부·topology 등의 객체는 제외한,
표에 나열한 C 할당의 소계다.

제어 session 수를 `S`라 하면 session마다 `peer_control_session` 223,256B,
`peer_tls_conn` wrapper 96B, TCP RX/TX buffer `2 × 73,732B`가 추가된다.
합계는 **370,816S B**이며 OpenSSL 내부 메모리와 kernel socket buffer는 별도다.
동일 peer와의 제어 session이 한 개 또는 양쪽 initiator 방향으로 두 개일 수 있으므로,
S를 무조건 n-1로 고정하지 않는다.

활성화된 Pod-pair channel마다 다음 추가 할당도 발생한다.

| channel별 할당 | 크기 |
|---|---:|
| handle table: `4095 × 108B` | 442,260B |
| TX slot table: `8192 × 32B` | 262,144B |
| RX slot table: `8192 × 20B` | 163,840B |
| slot tracking bitmaps 등 | 3,144B |
| `peer_pair_protocol` | 213,248B |
| 위 메타데이터 소계 | **1,084,636B** |
| 일반 RX/TX frame 및 pair TX/RX frame buffer 네 개 | **262,448B** |
| channel당 합계 | **1,347,084B = 1.285 MiB** |

channel 수를 `C`라 하면 `1,347,084C` B다. QP만 준비되고 channel은 아직 없을 수
있으므로 항상 `C=Q`로 계산하지 않는다. closed channel에 할당을 보존하는 경우도 있어
정확한 현재 값은 할당이 남은 channel 수로 센다.

H2 connection에 해당하는 bridge connection마다 별도로 다음 할당이 있다.

```text
TX staging       =  2 MiB
RX staging       = 16 MiB
RX extent table  = 8192 × 16B = 128 KiB
합계             = 18.125 MiB / 할당된 connection
```

connection의 896B 관리 구조체는 이미 `peer_connection_worker`의 고정 table에 포함된다.
여기서 connection은 RPC 하나가 아니라 H2 byte stream이다. connection buffer 할당 수를 `T`라
하면 `18.125T` MiB이며, node 수나 QP 수만으로 T를 결정할 수 없다.

## 6. 4-node/16-worker의 조건별 소계

WRITE_WITH_IMM으로 모든 peer에 연결해 Q=48이고, 모든 QP에 channel이 하나씩 있어
C=48이라고 가정한다.

| 단계 | 누적 소계 |
|---|---:|
| RDMA 엔진 메타데이터 | 3.272 MiB |
| 나열한 native 고정 table 및 pair 예약 포함 | 49.624 MiB |
| 활성 channel 48개의 table/frame buffer 포함 | 111.288 MiB |
| QP TX/RX ring 및 HELLO/scratch 포함 | 303.294 MiB |
| 예시로 peer당 control session 하나씩, S=3인 경우 | **304.355 MiB** |
| 여기에 bridge connection도 48개 할당된 경우 | **1,174.355 MiB** |

마지막 두 값에도 동적 WRITE length/hold, NIC queue, SDK 객체, OpenSSL 내부/socket buffers,
IPsec HW 자원, thread stack, proxy arena, topology, H2/Rust/Linkerd 상태, Host DMA
자원은 포함하지 않았다. 따라서 프로세스 전체 RSS나 실제 DPU memory usage로
해석하지 않는다. 현재 메모리 사용의 큰 항목은 작은 fence/hash보다 QP ring,
channel table, connection staging이다.

## 7. SEND 경로와 지원 상한

`rdma-send`는 다른 엔진이므로 WRITE 엔진 구조체와 동시에 더하지 않는다.
n=4/L=3에서 주요 aggregate는 다음과 같다.

| SEND + DPA | 크기/worker |
|---|---:|
| `peer_dpa_device_state` | 77,056B |
| `peer_dpa_shared` | 187,648B |
| ARM `ctx` | 72,552B |

SEND lane의 DPA 상태는 2,944B, shared status는 16,448B다.
`peer_dpa_shared = 131968 + 18560L` B이며 ARM `conn`은 예약 lane당 22,776B다.
기본 설정에서 payload slot backing은 QP마다 TX 8 MiB + RX 8 MiB로 총 16 MiB다.
packed SEND TX와 arena RX 등 별도 경로의 메모리는 해당 옵션·pool 사용량에 따라 달라진다.

배열 설정은 현재 `2 <= n <= 129`, `1 <= W <= 16` 범위를 허용한다. 그러나
native manager의 기본 association limits에는 **전체 lane 320개 상한**이 별도로 있다.
모든 peer 연결에는 `W(n-1) <= 320`도 만족해야 하며, W=16이면 기본 상한은 n=21이다.
큰 n의 구조체를 빌드할 수 있다는 사실만으로 해당 크기의 cluster 연결이 보장되지는 않는다.

현재 node별 QP 1개 제한은 기존 Pod-pair transport에 적용한 admission 제한이다.
서로 다른 Pod pair의 QP 공유는 아직 구현되지 않았다. 같은 peer의 두 번째 Pod pair를
기존 QP로 multiplex하는 것으로 해석하지 않는다.
