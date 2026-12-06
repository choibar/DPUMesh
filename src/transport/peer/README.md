# Peer 디렉토리 안내

이 디렉토리는 DPU 사이에서 Pod의 connection을 전달하는 코드다. **누가 통신할 수 있는지 확인하는 제어 경로**와 **허가된 데이터를 옮기는 RDMA/DPA 경로**를 함께 구현한다. Native Host↔DPU DMA 자체는 인접한 `common/`, `host/`, `dpu/`의 책임이다.

현재 `peer_node_new()`가 구성하는 데이터 경로는 **WRITE_WITH_IMM + DPA**다. 노드 간 제어 메시지는 **TCP 위의 TLS 1.3**, 데이터 패킷 보호는 **NIC inline IPsec**을 사용한다. `peer_carrier_tcp.c`가 존재한다고 해서 현재 운영 데이터 경로가 TCP로 전환되는 것은 아니다.

기본값은 아래의 Pod-pair 경로다. `DPUMESH_PEER_POOL=node-h2`는 D단계의 **1..16-worker**
node pool을 선택한다. [peer_node_pool.c](peer_node_pool.c)는 signed required peer/방향,
단일 pinned control session, node IPsec association과 raw QP grant를 관리하고 Rust worker가
요청 없이 H2를 prewarm한다. `DPUMESH_NODE_POOL_FIXTURE=1`은 별도의 시험용 RPC policy와
Host backend 연결을 활성화한다. C단계의 `node_pool_http.rs`와 app `node_pool.rs`는 검증된
source Host origin·VIP discovery를 공유 H2에 연결하고 RPC마다 실제 Linkerd policy를 적용한다.
이 경로에서는 B fixture를 끈다. [진행 상태와 검증](../../../design/RDMA_NODE_POOL.md)을 참고한다.

## Node-H2 worker 매핑 설정

양쪽 DPU proxy에서 `DPUMESH_PEER_POOL=node-h2`와 동일한 `DPUMESH_PEER_MAPPING`을 설정한다.
`fixed`(기본값)는 worker *i*를 상대 *i*에 연결한다.
`p2c`는 송신 worker *i*에서 상대 *i*와 *(i+1) % N*에 각각 QP/H2 한 개를 미리 연결한다.
N은 양 노드에서 동일한 worker 수(2..16)다. N=15면 node pair에 QP/H2 연결 30개를 사용한다.
매핑을 바꿀 때는 두 proxy를 재시작한다. 최초 업데이트에는 변경된 lane 용량으로
ARM runtime, peer DPA 코드, crypto owner, Linkerd를 함께 빌드한다.

- Linkerd가 정한 endpoint에 새 RPC를 보낼 때마다 두 lane 중 하나를 추첨한다.
  Primary와 sub의 부하가 각각 A, B이고 합이 양수이면 sub 선택 확률은
  `(1 - α) / 2 + α × A / (A + B)`다. 송신 proxy가 시작할 때
  `DPUMESH_PEER_P2C_ALPHA`(0~1, 기본값 0.35)를 읽는다. 부하가 7:3이면
  기본값에서 sub 선택 확률은 57%다. α=0이면 50%, α=1이면 70%다.
  진행 중인 RPC는 원래 lane에서 완료한다.
  두 worker 모두 PMU 값이 있으면 `remote_worker_instr_ps + remote_pending_instr_ps`를,
  그렇지 않고 양쪽 CPU 표본이 있으면 `remote_busy_permille`을 부하로 사용한다.
  P2C에서 `DMESH_WORKER_INSTR`의 기본값은 1이다. 표본 집계에는 기존 `DMESH_FLOWSTAT_MS`를 쓴다.
  유효한 부하가 같으면 둘 다 0인 경우를 포함해 50:50으로 나눈다. 비교 가능한 최신 표본이
  없으면 primary를 우선한다. 한 lane만 사용 가능하면 해당 lane을 사용한다.
  Migration의 원격 부하 점수에는 같은 선택 확률로 가중 평균한 값을 사용한다.
- 원격 endpoint 후보가 있는 새 client flow는 기존 capacity와 pair eligibility를 만족하는 worker를 stride 2로 찾는다.
  15 worker를 1부터 표기하면 1, 3, …, 15, 2, 4, …, 14 순으로 반복한다.
  짝수 개일 때도 양쪽 순서를 모두 방문한다. Backend OPEN은 요청된 worker에 배정하며 migration은 기존 부하 감소 조건을 적용한다.

## 고정 매핑의 Inter-node worker load balancing

[peer_load_balance.c](peer_load_balance.c)는 worker load의 wire codec, freshness,
양쪽 worker 부하 비교를 담당한다. Dispatcher의 기존 `least-instr` OPEN 및
migration target 선택에 `peer_node` → `peer_node_pool` callback으로 연결한다.
기존 pair별 eligible 제한과 worker capacity, backend의 고정 worker 배정은 유지한다.

- `DMESH_FLOWSTAT_MS` 집계가 끝날 때 동일 snapshot을 게시한다. 기본 1000ms,
  0이면 게시 및 remote LB가 꺼진다. 별도 remote timer나 100ms 통계 복사 변경은 없다.
- 기존 TCP/mTLS control session에서 `PEER_SEC_WORKER_LOAD`를 교환한다.
  Control owner인 `dmesh-control`은 `DMESH_CONTROL_CPU`(기본 0)에 고정한다.
  Node-H2는 sharded runtime을 요구하며 Rust worker core 목록에서 그 CPU를 제외한다.
  예: 16-core ARM의 `PROXY_CPUS=1-15`, `DMESH_NUM_WORKERS=15`에서는 control CPU 0,
  Wi CPU i+1. 운영 cpuset에서 control CPU 접근이 허용되어야 하며 pin 실패 시 시작을 거부한다.
- 기존 `dmesh_worker_load.flow_instr_ps`, `pending_instr_ps`, `worker_instr_ps`는
  **local node의 통계만** 유지한다. Local 점수는 기존 `least-instr`와 동일한
  `flow_instr_ps + pending_instr_ps`다. `worker_instr_ps`는 기존의 선택적 전체 local
  thread 측정값이며 local 점수를 대체하지 않는다. `placement.c`의 local 정책은 그대로다.
- 송신용 `peer_lb_local_snapshot`과 수신용 `peer_lb_remote_snapshot`을 별도 타입으로
  분리한다. Peer에서 받은 값은 `remote_flow_instr_ps`, `remote_pending_instr_ps`,
  `remote_worker_instr_ps`, `remote_busy_permille`에만 저장하며 local 통계에 합치지 않는다.
  `remote_flow_instr_ps`는 상대 worker의 **client flow 합계**이므로 이 flow의 server 비용이
  아니다. Server-side 및 driver 작업까지 보는 remote 점수에는 `remote_worker_instr_ps`를 쓴다.
- Inter-node 선택의 점수는
  `max(flow_instr_ps + pending_instr_ps, remote_worker_instr_ps + remote_pending_instr_ps)`다.
  낮을수록 우선하며, 동점이면 양쪽 합계, local flow+pending, assigned 수, 기존 cursor 순이다.
  Pending은 각 node의 아직 측정하지 못한 client flow에 대한 기존 추정치다.
  Remote flow 통계와 CPU 사용률은 교환하지만 이 점수의 대체 지표로 쓰지 않는다.
- Migration은 timer/flow 상태 조건 외에 **현재 local worker CPU ≥ 80%**와
  **현재 local worker CPU − 목적지 local worker CPU ≥ 15%p**를 요구한다.
  `DMESH_MIGRATE_SOURCE_BUSY_MIN_PERMILLE`(기본 800)와
  `DMESH_MIGRATE_BUSY_DIFF_MIN_PERMILLE`(기본 150)를 proxy 시작 환경에 설정하면
  재빌드 없이 두 임계값을 바꿀 수 있다. 단위는 `busy_permille`이며 범위는 0..1000이다.
  범위를 벗어나거나 숫자가 아닌 값은 기본값을 사용한다. 경계값은 포함한다
  (source=800/target=650 허용, source=800/target=651 제외).
  기존 `busy_permille`의 유효한
  thread CPU 표본으로 판단하며, 표본이 없으면 해당 migration을 허용하지 않는다.
  CPU 차이 조건으로 후보를 먼저 필터링한 뒤 기존 pair/capacity/peer health 조건과 부하 정책을
  적용한다. Remote CPU 퍼센트를 이 local 임계값에 합치지 않는다.
  그 뒤에도 현재 worker보다 부하 점수가
  **엄격히 낮은** 목적지가 있어야 수행한다. Local/fallback은
  `flow_instr_ps + pending_instr_ps`, remote 통계 적용 시에는 위 `max(local, remote)`를
  현재 worker와 목적지에 동일하게 적용한다. 현재 worker는 목적지 후보에서는 제외하되
  capacity가 꽉 찼거나 pair 제한으로 제외돼도 비교 기준에 포함한다.
  점수가 같으면 sum/assigned/cursor tie-break만으로 migration하지 않는다.
  Remote 비교에는 현재 worker의 remote instruction 통계도 필요하며, 없으면 기존처럼
  local 비교로 fallback한다. 최초 OPEN 선택과 timer 값은 바꾸지 않는다.
  이 조건은 현재 snapshot의 부하 감소를 비교하며, 이동 후의 부하는 예측하지 않는다.
- 모든 eligible 후보에 유효한 `remote_worker_instr_ps`가 있어야 remote 점수를 반영한다.
  없으면 **기존 local flow 정책**으로 돌아가며 CPU 기반으로 전환하지 않는다.
  `DMESH_WORKER_INSTR` 기본 OFF는 유지하므로, remote 점수를 반영하려면 상대 node에서
  `DMESH_WORKER_INSTR=1` 및 정상적인 PMU 측정이 필요하다. Local의 전체-thread PMU 유효성은
  local flow 점수를 쓰는 데 필요하지 않다.
- Wi↔Wi lane affinity는 바꾸지 않는다. OPEN 시 endpoint가 아직 정해지지 않은 Service VIP는
  signed topology의 모든 remote 후보 node를 보수적으로 고려한다(각 성분의 최댓값).
  Direct Pod IP는 해당 node만 고려한다. Local-only 목적지는 기존 local 정책을 사용한다.
- Session/association에 묶인 통계만 수신한다. Duplicate sequence는 freshness를 갱신하지
  않는다. 수신 시점부터 `3 × min(local period, remote period)` 후 만료한다.
  필요한 peer 중 하나라도 통계/lease가 없거나 만료되면 기존 local 정책으로 돌아간다.
  Retire 시 cache를 지우며, telemetry queue가 차면 최신 snapshot만 재시도한다.
  Lease/retirement 메시지용 queue 여유를 남겨 둔다.

Wire 크기는 body `24 + 32 × workers` bytes와 control header 64 bytes다.
15 worker, 1초 주기이면 방향별 568 B/s, peer pair 양방향 1,136 B/s이며
TLS/TCP/IP overhead는 별도다. Worker record는 순서대로 flow/pending/worker instructions/s
(각 8 B), busy permille(4 B), validity(4 B)다. Load body는 **v2**이며 이전 v1 layout은 거부한다.
Authenticated control protocol은 **v5**이므로
양쪽 ARM runtime을 함께 rebuild해야 한다. Data H2 codec/lane protocol은 변경하지 않는다.
Migration timer 기본 OFF도 유지하며, 이 변경이 앞서 관찰한 peer shutdown/fence 문제를
해결했다고 가정하지 않는다.

로컬 검증은 `make test-peer-load-balance`를 사용한다. Signed topology와 mTLS는 실제
코드를 loopback으로 실행하고 NIC/crypto/worker 부하는 mock한다. 1/4/15/16 worker,
local/remote 통계 분리, local flow 기준 유지, remote PMU 부재 시 local fallback,
remote server hot spot, OPEN/migration 선택, 동일 집계 주기, stale/replay/backpressure,
association 폐기 및 control CPU pin을 검증한다. 실제 DPU/노드에는 접속하지 않는다.

## Node-H2 migration과 lane 오류 격리

- Inter-node migration은 host client flow를 drain하고 재연결을 새 worker로 배정한다.
  먼저 PREPARE로 Host→target flow를 만들고 native READY와 Host SPARE_READY를
  확인한 뒤 source에 GOAWAY를 보낸다. 준비 실패·시간 초과·target 장애 시에는
  source를 유지한다. `DMESH_MIGRATE_SPARE=0`으로 이 순서를 우회할 수 없다.
  기존 RPC는 원래 worker의 H2 stream에서 응답 body까지 완료한다. 새 RPC만
  target worker가 이미 가진 shared H2에 새 stream을 연다. Migration 때문에
  QP/H2를 이동·재생성하거나 Pod 등록을 revoke하지 않는다.
- Host flow의 GOAWAY와 inter-node shared H2의 GOAWAY는 별개다. Host의
  graceful drain은 기존 RPC를 기다린다. 개별 RPC 취소는 그 stream만 reset한다.
- H2 driver 종료/실패 시 해당 `(peer, worker)` lane만 quarantine한다. 기존
  control session으로 `PEER_SEC_NODE_LANE_FAILED`를 보내 상대의 같은 lane도
  차단한다. Body는 누적 worker bitmask 4 B이고, session/association/epoch로
  검증한다. 새 실패가 생길 때만 보내며 queue가 차면 다음 control turn에 재시도한다.
- 실패한 lane에서는 신규 stream·read/write·재attach를 거부한다. OPEN 및
  migration target에서 제외하며 오래된 steer도 다시 확인한다. 이 health 필터는
  통계가 만료되거나 local placement 정책을 사용하더라도 적용한다.
- 다른 lane의 H2/QP, node IPsec association, control heartbeat는 유지한다.
  단, control lease/권한 상실, crypto owner 오류 및 runtime 종료는 기존대로
  association 전체를 retire한다. Full `TRANSPORT_READY`는 하나라도 실패하면
  false이며, 이 health 표시는 정상 lane을 닫는 명령이 아니다.
- Quarantine된 lane은 현재 pool instance에서 자동 복구하지 않는다. 깨진 H2의
  잔여 바이트 위에서 handshake를 재시작하지 않으며, 명시적인 pool 종료/재구성 때
  기존 reader fence를 지킨 뒤 정리한다. Peer별 자동 lane 복구는 별도 기능이다.
- `make test-peer-migration`: NIC/crypto mock 및 loopback control로 1/4/16 worker
  격리·lease 유지·정상 lane 통신을 검증한다. 실제 HTTP server를 메모리 carrier로
  실행하여 migration 중 기존 RPC 완료, 새 worker RPC, 다른 stream 취소 후에도
  두 shared H2 연결이 유지되는지 inline/spawn 모드 모두 검사한다. 실제 E2E는 없다.

## 한눈에 보는 구성

| 기능 단위 | 답하는 질문 | 먼저 볼 파일 |
|---|---|---|
| 노드 runtime 조립 | 무엇을 생성하고 어떤 순서로 진행·종료하는가? | [peer_node.c](peer_node.c) |
| 신원·등록·topology | 이 Pod와 노드를 현재 신뢰할 근거가 있는가? | [peer_authority.h](peer_authority.h), [local_control_session.c](local_control_session.c) |
| 노드 간 제어 | 상대 노드와 연결 허가·키 교체·철회를 어떻게 합의하는가? | [peer_manager.h](peer_manager.h), [peer_association.h](peer_association.h) |
| NIC 암호화 설정 | 누가 NIC에 키와 송수신 규칙을 설치하는가? | [peer_crypto_client.h](peer_crypto_client.h), [peer_crypto_owner.c](peer_crypto_owner.c) |
| connection·채널 | OPEN, DATA, ACK, FIN과 버퍼·handle 수명을 어떻게 관리하는가? | [peer_connection_io.h](peer_connection_io.h), [peer_channel.h](peer_channel.h) |
| pair 연결·프레임 | 허가를 worker 연결에 적용하고 데이터를 어떻게 표현하는가? | [peer_pair_transport.h](peer_pair_transport.h), [peer_pair_protocol.h](peer_pair_protocol.h) |
| ARM RDMA 어댑터 | 전송 요청을 어떻게 DPA 작업으로 게시하는가? | [peer_carrier_write_imm.c](peer_carrier_write_imm.c), [peer_write_imm_dpa.c](peer_write_imm_dpa.c) |
| DPA 실행 | 실제 NIC 작업·완료·알림을 누가 처리하는가? | [device/peer_write_imm_dpa.c](device/peer_write_imm_dpa.c) |

물리적으로는 다음 세 영역이다. 아래 기능별 구분은 파일 이동을 뜻하지 않는다.

```text
peer/
├── peer_*.c / peer_*.h   ARM runtime, 제어·등록, 공통 형식과 API
├── local_*.c / local_*.h 로컬 Host↔DPU 제어 세션과 등록 메시지 규격
├── peer_crypto_owner.c  별도 프로세스의 진입점
├── meson.build          ARM 라이브러리와 crypto owner 빌드
├── device/              DPA 실행 코드와 내부 상태
└── legacy/              현재 빌드에서 제외된 이전 구현
```

## 실행 주체와 전체 흐름

| 실행 주체 | 소유하는 상태와 역할 |
|---|---|
| runtime의 dispatcher/등록 제어 | topology와 등록 상태 갱신·철회. worker와 manager는 authority snapshot을 보유해 읽는다. |
| runtime의 peer manager 전용 스레드 | 노드 간 TLS 제어 세션과 association 상태. worker에게 명령을, crypto client에게 하드웨어 설정 요청을 보낸다. |
| runtime의 ARM data worker | connection, channel, pair transport, QP 관련 상태와 진행. manager와는 mailbox로 명령·결과를 교환한다. |
| 별도 `dpumesh_crypto_owner` 프로세스 | DOCA Flow/DPDK를 통해 NIC의 IPsec SA와 forwarding/drop 규칙을 관리한다. |
| DPA thread | ARM이 게시한 작업을 실행하고 NIC WQE/CQE, 수신 알림과 완료 상태를 처리한다. |

노드 간 연결은 다음 관계로 만들어진다.

```text
검증된 등록·topology (authority)
          │ 신원·허가 근거
          ▼
peer manager ── TCP/TLS 제어 ── 상대 노드의 peer manager
     │
     ├── mailbox 명령/결과 ── ARM worker의 pair transport
     │
     └── crypto client ── UNIX socket ── crypto owner ── NIC IPsec 설정
```

허가된 connection의 주요 송신 경로는 다음 순서로 읽으면 된다. 함수 호출을 전부 나열한 그림은 아니며, 수신은 반대 방향으로 처리된다.

```text
Linkerd Rust bridge (linkerd/doca/src/peer.rs)
  → peer_connection_io           : 바이트 I/O, RX/TX 버퍼와 token
  → peer_channel          : connection 상태, ACK와 데이터 보관 책임
      └─ peer_pair_protocol   : 내부 메시지 ↔ dmesh4/1 프레임 변환
  → peer_pair_transport   : 허가된 pair 연결 선택·유효성 확인
  → peer_carrier_write_imm   : 등록된 송신 원본과 원격 byte ring 관리
  → peer_write_imm_dpa    : descriptor 게시와 완료 ID 추적
  → device 엔진          : NIC WRITE/IMM 실행과 CQ 완료 처리
```

연결 설정·키 교체·종료에서는 manager와 worker가 추가로 협력한다. manager는 worker의 QP를 직접 조작하지 않으며, 암호화 규칙 설치는 crypto owner의 완료 응답으로 확인한다.

## 이름이 비슷한 개념 구분

| 용어 | 이 코드에서의 의미 |
|---|---|
| peer connection | Linkerd에 제공하는 논리적인 양방향 바이트 연결. OPEN/DATA/FIN과 ACK 상태를 가지며, 한 H2 연결의 여러 H2 stream을 함께 운반할 수 있다. |
| channel / pair channel | connection들을 담는 DPU 간 논리 채널. 현재 pair 경로에서는 검증된 Pod pair와 연결된다. |
| association | 제어 계층에서 합의한 보안 관계. 키 epoch, 허가 lease와 NIC 암호화 규칙의 수명을 묶는다. |
| lane / QP | 실제 RDMA 연결과 그 식별자. association과 worker 연결 상태에 결합된다. |
| DPA context / EU | context는 작업 FIFO와 엔진 상태의 단위이고, EU는 thread가 배치되는 실행 자원이다. ARM worker ID와 항상 같은 번호·개수인 것은 아니다. |

H2 stream은 HTTP/2 연결 안의 개별 요청·응답이며 peer connection과 1:1로 대응하지 않는다. 코드의 API·자료형은 connection으로 부르되, 기존 wire 메시지 이름 `STREAM_OPEN`, `STREAM_ACK`, `STREAM_FIN` 등의 식별자와 숫자 값은 유지한다.

`peer_control_session`은 **DPU↔DPU mTLS 제어 세션**을 관리한다. `local_control_session`은 **같은 노드의 paired Host↔DPU 제어 세션과 등록 수명**을 관리한다. Host 측 신뢰 daemon인 `dpumeshd`와 TLS 세션을 유지하고, 각 Pod의 Comch 연결에서 받은 assertion을 이 세션에 결합해 검증한다. dispatcher는 이를 통해 등록·철회를 authority에 연결한다. Host↔DPU Comch 세션은 upstream의 프로토콜 10을 따르며, `SHUTDOWN=22`·`TAILS=23`을 유지한다. 선택적 등록 확장은 `REG_CHALLENGE=24`·`REG_ASSERTION=25`를 사용한다. Host 라이브러리와 앱은 공개 ABI 6 기준으로 다시 빌드한다.

## 기능별 파일 안내

### 1. Runtime 진입점과 공통 정의

| 파일 | 역할 |
|---|---|
| [peer_node.c](peer_node.c) / [peer_node.h](peer_node.h) | runtime 조립. 장치, DPA owner, transport, connection worker, crypto client와 manager를 생성하고 진행·종료를 연결한다. 원격 endpoint 조회도 제공한다. |
| [peer_config.h](peer_config.h) | cluster/worker/QP 예산, 큐·arena 크기, 각종 상한과 timeout 등 빌드 시 설정. 공유 layout을 바꾸는 값은 ARM/DPA를 함께 재빌드해야 한다. |
| [peer_profile.h](peer_profile.h) | ARM 경로의 wall/CPU 시간, 이벤트 trace, 전송 크기 분포 측정 도우미. |
| [meson.build](meson.build) | ARM `libdmesh_peer.a`의 실제 소스 목록과 별도 `dpumesh_crypto_owner` 실행 파일 정의. |

### 2. 신원·등록·Topology

| 파일 | 역할 |
|---|---|
| [peer_identity.c](peer_identity.c) / [peer_identity.h](peer_identity.h) | 등록 incarnation, Pod pair, C/Rust bridge용 `peer_flow_origin`과 검증된 claims 자료형 및 비교 함수. Metadata 해석, 등록 seal 생성·검증, 키 로딩, feed MAC·topology 서명 검증 API와 구현도 모은다. |
| [local_registration_protocol.h](local_registration_protocol.h) | trusted node agent와 공유하는 challenge·등록 assertion 및 paired-host PING·UNREGISTER·STATUS 요청/응답 형식. Native DMA descriptor와 별도 ABI다. |
| [peer_topology.c](peer_topology.c) / [peer_topology.h](peer_topology.h) | 검증된 topology 문서 본문의 Node·Pod·Service·Endpoint 파싱과 테이블 표현. 서명 검증·게시 수명 관리는 상위 계층과 분담한다. |
| [peer_authority.c](peer_authority.c) / [peer_authority.h](peer_authority.h) | topology snapshot 게시·참조 수명, 현재 Host session 등록과 Pod 신원 조회, 등록 철회 및 자원 재사용 차단. |
| [local_control_session.c](local_control_session.c) / [local_control_session.h](local_control_session.h) | dispatcher 측 등록 제어와 paired-host TLS 서버. 설정 로딩, 인증된 세션의 PING·UNREGISTER·STATUS 처리, topology 갱신, assertion 등록과 철회를 authority에 연결한다. TLS 소켓·callback은 구현 내부에 두며, assertion 자체는 Comch로 들어온다. |

### 3. 노드 간 제어와 암호화

| 파일 | 역할 |
|---|---|
| [peer_manager.c](peer_manager.c) / [peer_manager.h](peer_manager.h) | 노드 제어 세션, association registry, worker mailbox와 crypto adapter를 조정하는 owner. OPEN부터 활성화·rekey·철회까지 진행한다. |
| [peer_control_session.c](peer_control_session.c) / [peer_control_session.h](peer_control_session.h) | 노드 간 제어 연결 한 개의 TLS handshake, topology key pinning, HELLO·제어 session ID 계산과 lease, 보안 제어 메시지 송수신. |
| [peer_tls.c](peer_tls.c) / [peer_tls.h](peer_tls.h) | byte carrier와 독립적인 TLS 1.3 계층. 상대가 제시한 공개키를 제공하며, topology의 노드 키와 맞는지는 상위 제어 계층이 확인한다. |
| [peer_control_protocol.c](peer_control_protocol.c) / [peer_control_protocol.h](peer_control_protocol.h) | DPU 간 HELLO·PROPOSE·lane 준비·활성화·rekey 등 제어 메시지 형식과 encode/decode. 버전·길이·필드 검증과 키 파생·grant 검증에 쓰는 binding/lane의 정규 직렬화도 담당한다. |
| [peer_association.c](peer_association.c) / [peer_association.h](peer_association.h) | association의 키 epoch, lease, 자원 예산, 하드웨어 작업·완료, rekey와 quarantine 상태 머신. Pinned TLS와 binding을 결합한 방향별 IPsec 키 파생도 내부에서 담당한다. |
| [peer_crypto.h](peer_crypto.h) | manager가 사용하는 암호화 adapter 계약: `submit`, `poll`, `fd`, `healthy`와 완료 자료형. |
| [peer_crypto_ipc.c](peer_crypto_ipc.c) / [peer_crypto_ipc.h](peer_crypto_ipc.h) | client와 owner가 공유하는 UNIX socket 메시지 형식·codec. |
| [peer_crypto_client.c](peer_crypto_client.c) / [peer_crypto_client.h](peer_crypto_client.h) | runtime 측 IPC client. 접속·재접속, 요청 추적, 완료 수신, owner 단절 시 결과 불명 보고. |
| [peer_crypto_owner.c](peer_crypto_owner.c) | 별도 실행 파일의 `main()`, IPC 서버, NIC IPsec SA·Flow 규칙 적용. runtime 라이브러리에 포함하지 않는다. |

### 4. Stream·채널·Pair 연결

| 파일 | 역할 |
|---|---|
| [peer_connection_io.c](peer_connection_io.c) / [peer_connection_io.h](peer_connection_io.h) | Rust 쪽 연결 I/O와 channel 계층 사이의 어댑터. 출발 등록 재검증, 원격 목적지 확인, connection token, arena TX와 RX staging, FIN·detach를 관리한다. |
| [peer_channel.c](peer_channel.c) / [peer_channel.h](peer_channel.h) | connection OPEN/DATA/ACK/FIN, handle 할당, 허가 검사, 데이터 보관·해제와 채널 수명. 실제 NIC 동작은 transport에 위임한다. |
| [peer_pair_transport.c](peer_pair_transport.c) / [peer_pair_transport.h](peer_pair_transport.h) | channel과 실제 carrier 사이의 worker 측 연결 관리. manager mailbox 명령을 QP 준비·활성화·정지·파괴에 반영하고, grant와 등록 수명을 검증한다. driver/group 어댑터와 active slot 목록도 정의한다. |
| [peer_pair_protocol.c](peer_pair_protocol.c) / [peer_pair_protocol.h](peer_pair_protocol.h) | pair별 dmesh4 codec과 connection 상태. 내부 channel 메시지와 compact DATA 프레임을 변환하고 READY/RELEASE/RELEASE_ACK에 따른 slot 재사용을 관리한다. |
| [peer_carrier.h](peer_carrier.h) | carrier의 공통 연산과 TX/RX/frame lease 계약. TCP 소켓과 RDMA 구현의 구체 동작을 상위 계층에서 분리한다. |
| [peer_carrier_tcp.c](peer_carrier_tcp.c) | TCP carrier 구현. 현재 node 초기화에서는 manager의 TLS 제어 연결에 사용한다. |

`peer_pair_protocol`은 **프레임 표현과 connection slot 상태**, `peer_pair_transport`는 **worker의 연결·허가·자원 수명**을 담당한다. 둘의 `pair`는 Pod pair를 가리키며, transport 파일이 데이터 codec을 직접 대체하지 않는다.

### 5. ARM RDMA 설정과 DPA 요청 게시

| 파일 | 역할 |
|---|---|
| [peer_carrier_write_imm.c](peer_carrier_write_imm.c) | WRITE_WITH_IMM carrier. bootstrap, 등록된 byte ring, 송신 arena 원본 참조, 공간·credit, 누적 완료 바이트에 따른 원본 해제를 처리한다. MTU·시간·용량 검사와 wrap buffer 매핑 helper도 이 구현 안에 있다. |
| [peer_node_carrier.h](peer_node_carrier.h) | B단계 1-worker용 raw node-H2 생성자와 header 없는 registered payload API. 별도 HELLO mode/version, TX/RX byte lease와 NIC/reader fence를 사용한다. `peer_node_new()`의 node-h2 mode에서 선택한다. |
| [peer_node_pool.c](peer_node_pool.c) / [peer_node_pool.h](peer_node_pool.h) | node association과 required-peer prewarm의 제어 owner, worker mailbox·single H2 attach/reader fence, raw I/O·lease gate와 readiness. 물리 QP는 worker만 조작한다. |
| [peer_write_imm_dpa.c](peer_write_imm_dpa.c) | ARM 쪽 DPA 어댑터. 공유 영역·장치 상태 초기화, QP 설치·설정·제거, descriptor 게시, 완료 ID→바이트 위치 변환, wait/notification과 fence 통계 조회를 담당한다. |
| [peer_write_imm_dpa.h](peer_write_imm_dpa.h) | ARM/DPA 공통 요청·상태 layout과 opcode, 정렬 검사, DPA drain 진입점 및 ARM 어댑터 API. SDK 타입은 전방 선언으로 둔다. |
| [peer_imm_native.c](peer_imm_native.c) / [peer_imm_native.h](peer_imm_native.h) | DOCA native RDMA 연결 생성·export/import·connect와 device/PD 관리. 연결 설정용이며 export 정보는 인증된 제어 경로로 교환한다. |
| [peer_dpa_owner.c](peer_dpa_owner.c) / [peer_dpa_owner.h](peer_dpa_owner.h) | DPA thread·affinity·MsgQ·알림 자원 수명과 ARM progress/arm 처리. runtime 계약과 worker별 EU 배치 계산도 이 헤더에 있다. |
| [peer_dpa_abi.h](peer_dpa_abi.h) | peer DPA thread 인자와 RDMA MsgQ 알림 형식. Host DMA ABI와 별개다. |
| [peer_write_protocol.h](peer_write_protocol.h) | pair용 dmesh4/1의 4바이트 데이터 헤더와 별도 node-H2 bootstrap mode/version, WRITE 상태, WR 식별자·누적 counter 도우미. dmesh4 데이터 wire에는 connection generation·sequence가 없고, RC 순서와 양방향 종료 절차가 재사용을 보호한다. |

현재 `peer_node.c`의 초기화는 worker당 DPA owner/context 하나를 구성한다. 이는 현재 native E2E 검증 구성이고, worker 수와 DPA context 수가 항상 같아야 한다는 계약은 아니다. `peer_dpa_runtime`의 group 선택과 EU 배치 도우미는 다른 비율의 배치도 지원한다.

새 raw node-H2 생성자는 `prepare_pair` 없이 물리 QP driver를 재사용한다. 상위 node control이
peer 인증과 양방향 IPsec 설치를 확인한 뒤 activate해야 하며, 생성이나 RDMA bootstrap 성공이
H2/node READY를 뜻하지 않는다. 이 API의 fake-DPA 검증과 운영 pair 경로의 E2E 결과를 구분한다.

### 6. DPA 내부 실행과 아카이브

| 파일/경로 | 역할 |
|---|---|
| [device/peer_runtime.c](device/peer_runtime.c) | 부착된 peer context들을 예산에 맞춰 순회하는 DPA thread 실행 루프. progress·STOP·idle yield를 처리한다. |
| [device/peer_write_imm_dpa.c](device/peer_write_imm_dpa.c) | 실제 WRITE/IMM/SEND 게시, DATA 병합, CQ 처리, credit·RQ repost, 완료 상태 writeback과 ARM 알림. CQ dispatch용 QPN→lane hash index의 검색·삽입·제거도 내부 함수로 처리한다. |
| [device/peer_write_imm_dpa_internal.h](device/peer_write_imm_dpa_internal.h) | `wim_device`, `wim_lane`, batch fence와 WRITE 범위 등 DPA 엔진 내부 상태와 bounded pending-work pool·lane별 ready queue 도우미. ARM 초기화 코드도 할당·초기화를 위해 참조하지만, 공유 요청·상태 ABI와는 분리한다. |
| [legacy/](legacy/README.md) | 이전 SEND, WRITE+Sync, ARM-only IMM 및 관련 helper·테스트 보존. 현재 ARM Meson 라이브러리, DPA app, `make test`에서 제외되며 실행 selector도 없다. |

DPA 소스와 헤더의 실제 빌드 의존성은 [../device/meson.build](../device/meson.build)에 있다. 이 디렉토리의 `meson.build`는 ARM 코드의 빌드 정의이고, `device/` 안의 코드를 ARM 라이브러리에 넣지 않는다.

## 수정할 때 시작할 곳

| 작업/증상 | 시작점과 확인 대상 |
|---|---|
| 등록 거부·Pod 신원·철회 | `local_control_session` → `peer_authority` → `peer_identity` / `local_registration_protocol` |
| topology 갱신·목적지 소속 | `peer_authority` → `peer_topology`; connection OPEN은 `peer_connection_io`에서도 재검증 |
| TLS handshake·노드 key 불일치 | `peer_control_session` → `peer_tls` → authority의 node key binding |
| 연결 허가·rekey·격리 | `peer_manager` → `peer_association` → `peer_pair_transport` / crypto adapter |
| NIC 암호화 설치 실패·owner 단절 | `peer_crypto_client` → `peer_crypto_ipc` → `peer_crypto_owner` |
| OPEN·FIN·ACK·connection 재사용 | `peer_connection_io` → `peer_channel` → `peer_pair_protocol` |
| 송신 버퍼가 너무 일찍 재사용되거나 해제되지 않음 | `peer_carrier_write_imm.c`의 원본 참조 → `peer_write_imm_dpa.c`의 완료 바이트 → DPA batch fence |
| WRITE coalescing·CQ counter·RQ repost | `device/peer_write_imm_dpa.c`와 내부 상태 헤더 |
| idle wake·MsgQ·DPA fairness | `peer_dpa_owner`, `peer_write_imm_dpa`, `device/peer_runtime` |
| 메모리·큐 크기 변경 | `peer_config.h` → 공통 ABI와 DPA 내부 상태 → layout 테스트 |

완료와 ACK는 구분해야 한다. descriptor가 소비됐다는 사실은 NIC 전송 완료가 아니며, 원격 STREAM_ACK도 로컬 NIC가 송신 원본을 더 이상 읽지 않는다는 증거가 아니다. 송신 원본은 완료된 바이트 범위 또는 성공한 QP 파괴 fence에 따라 해제한다. Rust reader/writer detach와 양방향 connection 종료 절차도 slot 재사용 전에 끝나야 한다.

## 외부 연결 지점과 검증

- [../dpu/dispatcher.c](../dpu/dispatcher.c): 등록 제어·authority와 peer node를 runtime에 연결한다. `peer_flow_origin` 조회 함수도 여기서 구현한다.
- [../../../linkerd2-proxy/linkerd/doca/src/peer.rs](../../../linkerd2-proxy/linkerd/doca/src/peer.rs): Rust와 node/connection I/O 사이의 FFI bridge.
- [../../../tests/README.md](../../../tests/README.md): 테스트별 범위. completion, connection 수명, dmesh4 slot 재사용, authority, DPA scheduling과 layout 검증을 찾을 수 있다.
- [../../../bench/peer-e2e/README.md](../../../bench/peer-e2e/README.md): 실제 Host↔Host native RDMA E2E fixture 실행 안내.
- [../../../design/RDMA_MEMORY_FOOTPRINT.md](../../../design/RDMA_MEMORY_FOOTPRINT.md): 자원·메모리 비용 분석.
- [../../../design/RDMA_NODE_POOL.md](../../../design/RDMA_NODE_POOL.md): node-pool 공유 설계 제안. 현재 구현과 구분해서 읽는다.

저장소 루트에서 ARM 라이브러리는 `ninja -C src/transport/build peer/libdmesh_peer.a`, DPA app은 `ninja -C src/transport/build device/dpa_kernel.a`로 빌드한다. Meson 구성이 완료된 환경이 필요하다. crypto owner는 필요한 DOCA Flow/DPDK 의존성이 있을 때 별도 target으로 생성된다.

처음 읽는다면 `peer_node.c` → `peer_connection_io.h` → `peer_channel.h` → `peer_pair_transport.h` → `peer_pair_protocol.h` → `peer_carrier_write_imm.c` 순서를 권한다. 실제 하드웨어 작업은 그다음 ARM `peer_write_imm_dpa.c`와 DPA `device/peer_write_imm_dpa.c`를 나란히 보면 연결된다.
