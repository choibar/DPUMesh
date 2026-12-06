# Native DPUMesh: lane당 단일 D2D H2 connection을 사용하는 RDMA node pool

작성일: 2026-11-05 · 개정일: 2026-11-20 · 상태: A·B·C단계 checkpoint, D단계 구현 및 2-DPU/16-worker Host/VIP 검증 완료

이 문서는 native Host DMA → DPU Linkerd → peer RDMA 경로를 공유 node pool로
변경하는 계약이다. **각 D2D RDMA lane에는 H2 connection을 정확히 하나만 두고,
여러 Pod pair의 RPC를 그 connection의 H2 stream으로 MUX/DEMUX한다.**
각 RPC의 최초 요청 HEADERS에 `dmesh-src`와 `dmesh-dst`를 전달한다. 수신 worker는
Pod UID로 workload identity와 목적지 endpoint를 복원하고 stream별 인가와 목적지 Host의
local H2/DMA connection 선택을 수행한다. Pod pair별 context ID 등록·ACK는 사용하지 않는다.
기준 배치는 node마다 ARM worker 16개와 worker별 RDMA DPA processing owner 하나이며,
각 peer의 같은 번호 worker 사이에 QP 하나와 H2 connection 하나를 둔다. 기존 intra-node의
downstream 배치와 같은 worker의 Host backend 생성 로직을 D2D까지 연장한다.
§0에 기록한 구현 외의 새 타입·API·환경변수·메시지는 제안이며 현재 구현이나 측정 성능을 뜻하지 않는다.

## 0. 구현 진행: 2026-11-20

기준 `52cccf2`에서 `feature/peer/per-node`를 만들었다. Linkerd submodule도 같은 이름의
브랜치에서 작업한다. A단계 checkpoint는 parent `2416beb`, Linkerd `25cb364f`다.
B단계 checkpoint는 parent `3e803a4`, Linkerd `4cc56f0b`이며 worker CPU 배정은 오름차순이다.
C단계 checkpoint는 parent `be1e245`, Linkerd `14e687ec`다.
기본 runtime은 per-Pod-pair 경로이며, `DPUMESH_PEER_POOL=node-h2`를 선택하면
node manager/raw carrier/H2 prewarm을 사용한다. B단계 1-worker baseline을 D단계에서
1..16-worker로 확장했다. C단계 adapter는 검증된 source Host
origin과 outbound discovery가 선택한 replica를 공유 node H2에 연결하고, 수신 RPC마다 실제
Linkerd inbound policy와 목적지 Host backend를 적용한다. B단계 RPC fixture는
`DPUMESH_NODE_POOL_FIXTURE=1`에서만 동작하며 시험용 policy를 사용한다.
C단계 검증에서는 이 fixture를 끄며, receiving adapter가 없으면 stream을 거절한다.

- [dmesh-node-pool](../linkerd2-proxy/linkerd/dmesh-node-pool/src/lib.rs): worker별 peer registry,
  mode/version·역할·revision·worker 일치 검증, 단일 사용 H2 handshake permit, RPC instance/stream
  binding과 현재 authority/policy callback, 고정 목적지/등록 참조, 취소·늦은 완료·drain과
  pending/active/retiring을 포함한 peer/RPC/Pod 상한을 구현했다.
- [wire codec](../linkerd2-proxy/linkerd/dmesh-node-pool/src/wire.rs): UUID의 무손실 16B 변환,
  canonical unpadded Base64url 22B/24B와 big-endian endpoint port, 중복·comma·padding·unused bits
  거절, application header 전체 overwrite와 수신 시 제거, trailer의 metadata 변경 거절을 구현했다.
- [IMM/DPA ABI](../src/transport/peer/peer_write_imm_dpa.h): 모든 ARM↔DPA descriptor를
  **64B 크기·64B 정렬의 단일 `wim_request`**로 통일했다. DATA와 control/lifecycle 명령은
  `type` 필드로 구분하고, `data`/`buffer`/`config`/`credit`/`control` union에서 해당 명령의
  필드를 사용한다. I/O·lifecycle FIFO와 DPA pending entry 모두 한 cacheline을 독점한다.
  DATA delta를 없애 DPA가 `tx_tail + data.bytes`를 계산하고
  HEAD는 명시적인 `credit.bytes`를 사용한다. 1..3B 조각, 독립 byte/request 완료 상한과
  DATA cap 소진 시에도 가능한 credit admission을 반영했다. **ARM/device를 함께 재빌드해야 한다.**
- `make test-peer-node-pool`은 실제 vendored H2와 1..3B로 나눈 in-memory byte carrier를 사용한다.
  한 H2에서 서로 다른 source/destination RPC, HPACK 작은 table/eviction, stream별 정책과 취소,
  잘못된 header/trailer 뒤 정상 RPC를 검증한다. policy와 backend delivery는 fixture이며 DMA가 아니다.
  `make test`는 실제 ARM publication/device drain, 64B cacheline FIFO wrap, stale generation, REMOVE fence,
  source/remote 위치·NIC 완료와 기존 per-pair/Host 회귀를 검증한다.

기본 4-node/16-worker layout에서 context당 `wim_shared`는 132,160B,
`wim_device`는 69,504B다. descriptor stride 축소는 하지 않으며 인접 명령의 cacheline 공유를
금지한다. 이는 구조체 layout 결과이며 RSS/성능 실측이 아니다.

B단계에서 추가한 구성요소는 다음과 같다.

- [node manager](../src/transport/peer/peer_node_pool.c): dispatcher 제어 owner와 worker 사이의
  bounded command/completion queue로 node association을 준비한다. 서명된 topology의 모든 원격
  `node=`를 required peer로 유지하고 `node_pool=source,destination,workers,revision`으로 요청
  방향을 검증한다. 누락·중복·역방향 중복·worker 불일치·revision rollback은 거절한다.
  TLS dial leader는 작은 node 이름이며 H2 client는 signed source다. 전용 `dmesh-node-h2/2`
  ALPN과 HELLO version을 확인하고 node/key/boot/control session·pool revision·방향에 IPsec
  exporter context를 결합한다. receiver가 SPI를 예약하며 기존 association의 양방향 RX/TX
  설치 barrier 뒤에만 QP를 활성화한다. authority 실효 시 worker의 BLOCK 처리를 기다리지 않고
  atomic producer gate부터 닫는다. 늦은 GRANT 완료로 그 gate를 다시 열지 않는다.
- [raw IMM carrier](../src/transport/peer/peer_node_carrier.h): 1-worker baseline용
  `peer_node_write_imm_dpa_driver_new()`와 header 없는 TX/RX byte lease,
  `peer_node_write_imm_send_payload()`를 추가했다. source는 region 시작 주소일 수 있고
  1..65,536B 그대로 WRITE/완료 회계한다. 기존 64B descriptor 격리는 유지한다.
  bootstrap의 node-H2 mode와 UID-header version이 다르면 QP metadata 적용 전에 거절한다.
  Pod-pair mode로 downgrade하지 않는다. 원본은 NIC CQ 또는 성공한 QP destroy까지 보관하며,
  held TX/RX lease와 실패한 fence는 retirement·mapping 재사용을 막는다.
  생성자는 node 인증/IPsec 권한을 부여하지 않으며, 상위 제어 owner의 검증과 activation이 필요하다.
- [H2 prewarm](../linkerd2-proxy/linkerd/dmesh-node-pool/src/h2.rs): vendored H2에
  `poll_initial_settings()`를 추가해 요청 없이 양단 초기 SETTINGS/ACK 처리와 ACK flush를 진행한다.
  단순 handshake permit 획득으로는 `Lane::ready()`가 성공하지 않는다. setup timeout은 설정 가능하며
  기본 30초다. timeout/실패한 lane에서는 두 번째 H2를 생성할 수 없다.
  `Pool::require_peers()`와 `transport_ready()`는 Pod/RPC가 없어도 전체 required set을 확인한다.
- [native worker I/O](../linkerd2-proxy/linkerd/doca/src/node_pool.rs): 기존 worker progress/arm/MsgQ
  loop에 raw byte I/O와 자동 H2 prewarm을 연결했다. lane instance당 한 번만 attach하며 setup
  실패 뒤 같은 QP에서 H2를 다시 만들지 않는다. baseline은 등록된 TX ring으로 H2 bytes를
  복사하며 64B arena headroom을 사용하지 않는다. NIC 완료 전 TX 공간을 재사용하지 않고,
  H2 reader가 붙어 있거나 destroy 결과가 불명확하면 QP/MR를 반환하지 않는다.
  required peer 전체의 보호된 carrier와 SETTINGS/ACK 준비를 `/ready`에도 반영하며
  준비 소실·authority lease 만료 시 다시 503을 반환한다.
- [worker-local backend](../linkerd2-proxy/linkerd/doca/src/node_backend.rs): 승인된 RPC의 고정
  local registration을 받아 기존 bounded `BACKEND_REQUEST` 경로로 Wi용 Host backend를 기다린다.
  publication에 검증된 origin을 보존하고 worker·UID·IP·session/epoch/generation을 대조한다.
  같은 UID의 새 등록으로 binding을 바꾸거나 다른 worker의 backend를 빌리지 않는다.
  timeout/철회/route retirement를 실패로 반환하며 local H2 owner가 I/O를 drop한 뒤 registry lease를 반환한다.
- [B단계 RPC fixture](../linkerd2-proxy/linkerd/doca/src/node_pool_fixture.rs): 검증된 node의
  source/destination UID 배치와 목적지 local registration을 대조해 worker-local Host H2 backend를
  만들고 request/response를 전달한다. 내부 UID header는 Host에 전달하지 않는다. setup/RPC/body와
  동시 작업에 상한을 두며, 종료된 lane의 늦은 RPC는 native worker를 참조하지 않는다.
  local registration watch는 pool 객체와 별도의 수명으로 보관한다. loopback probe는 시험 시작
  명령만 전달하며, D2D 데이터는 실제 IPsec 보호 RDMA를 사용한다.

검증: `make test`, `make test-peer-node-pool`(17 tests),
`make test-peer-node-backend`(25 tests), node-pool strict Clippy,
`ninja -C src/transport/build peer/libdmesh_peer.a device/dpa_kernel.a`,
`cargo check -p linkerd-app --features doca --locked`가 통과했다.
host-only 검증은 fake NIC/crypto/DmeshIo를 사용한다. 별도로 두 BlueField-3/DOCA 3.5에서
앱 Pod/RPC 0개 상태의 H2 prewarm과 단일 mTLS session 수렴, 첫 native Host backend의
`Accept`/`Read` 및 64B gRPC echo를 확인했다. producer gate 보강분을 포함한 최종 빌드에서도
두 RPC가 같은 H2 instance와 Host backend를 사용했고, Pod 생성·RPC 전후 QP bootstrap/H2
준비는 각각 한 번으로 유지됐다. required peer 중단 시 `/ready`가 503으로 내려갔으며 source
DPA receipt는 `error=0`이었다. [실장비 보고서](../bench-results/native-node-pool-b-20261120/report.txt)에
최종 바이너리·source hash, 로그와 시험 종료 후 정리 상태를 기록했다(local artifacts).
목적지 종료에서는 live DMA 참조 때문에 worker를 보수적으로 보관하는 기존 동작이 관찰됐다.
이를 프로세스 내부의 완전한 graceful cleanup 검증으로 간주하지 않는다.

C단계에서 추가한 구성요소는 다음과 같다.

- [HTTP connector](../linkerd2-proxy/linkerd/doca/src/node_pool_http.rs)는 source Host registration의
  UID/session/epoch/generation과 원래 VIP, discovery가 고른 endpoint의 Service UID·Pod UID·port를
  현재 signed snapshot에서 대조한다. 이미 준비된 `(Wi, peer node)`의 H2 sender만 사용하며
  application의 내부 UID header를 모두 덮어쓴다. local replica도 같은 검증과 정책 adapter로
  보낸다. managed 주소는 철회 후에도 기억하고 TCP fallback을 막으며, 외부 TCP 경로는 유지한다.
- [native RPC pin](../src/transport/peer/peer_node_pool.h)은 RPC의 source/destination·Service 관계와
  local registration을 고정한다. 새 Pod가 같은 IP를 써도 UID나 등록을 바꾸지 않으며 source가
  Service endpoint일 것을 요구하지 않는다. Host backend pin에는 첫 caller를 보관하지 않는다.
- [수신 policy adapter](../linkerd2-proxy/linkerd/app/src/node_pool.rs)는 signed Pod 이름과 namespace,
  실제 선택된 Pod endpoint의 수신 포트로 목적지 workload의 policy watch를 고른다.
  node-H2/2의 `dmesh-dst`는 destination Pod UID·port에 Service UID·IPv4 VIP·Service port를
  함께 넣는다. 수신 DPU는 signed topology의 Service UID, VIP/port와 선택된 Pod의 endpoint
  membership을 모두 대조하며 Pod만으로 Service를 추정하지 않는다.
  Service VIP·UID는 검증된 Service/Pod binding과 policy cache 구분에 유지한다.
  inbound policy 조회 주소는 실제 Pod IP:targetPort이며, controller의 `PortSpec` 조회에는
  검증된 Pod 이름·namespace·targetPort를 사용한다. backend DMA 주소도 검증된 Pod endpoint를
  사용하며 replica를 다시 고르지 않는다.
  실행 순서는 outbound policy → routing/LB → 선택된 Pod inbound policy → Host backend다.
  managed local/remote 요청은 source의 endpoint adapter에서 inbound를 선행 적용하지 않고,
  검증된 목적지 adapter에서 RPC별로 적용한다. 재시도에도 원래 Service VIP binding을 전달한다.
  RPC마다 복원한 source IP·ServiceAccount identity로
  기존 `FusedHttpPolicy`의 method/path/header 인가·filter·local rate limit을 적용한다.
  node policy store는 deny 상태로 시작하고 실제 HTTP policy를 기다린다. policy 갱신·controller
  stream 종료는 해당 RPC를 중단하며, backend setup 중에도 grant를 유지하지 않는다.
- H2 body는 flow control·trailer 검증과 함께 전달한다. 동시 RPC 수에 대한 worker/peer/Pod quota와
  별도 admission semaphore는 두지 않는다. Host backend 32개, body 2MiB,
  RPC/body 처리 구간 30초와 backend setup 5초 상한을 둔다. 취소된 upload는 종료하고 등록 참조는
  body/Host I/O가 끝난 뒤 반환한다. ABI descriptor의 64B cacheline 격리는 그대로 유지한다.
- controller는 optional signed Pod name·Service UID 필드를 추가한다. node mode의 endpoint는
  단일 IPv4/TCP·동일 Service/endpoint port, EndpointSlice owner Service UID·Pod UID/IP/node와
  namespace가 일치할 때만 게시한다. 미지원 port의 Service VIP는 managed 주소로 남기되
  replica를 게시하지 않는다. 이전 body 형식과 Host feed projection은 계속 읽을 수 있다.

B fixture의 source는 DPU probe이며 source Host DMA 경로의 검증을 대신하지 않는다.
C단계는 B probe를 끈 상태에서 실제 source Host→VIP→공유 node H2→destination Host의
64B echo, 정책 거절·복구, 새 UID의 Pod 교체와 stale discovery 거절을 실장비로 확인했다.
Pod와 정책이 바뀌어도 양단 QP bootstrap/H2 준비는 각각 한 번으로 유지됐으며 Host backend만
새 목적지 등록으로 생성됐다. policy watch 재연결 중의 요청은 bounded 취소될 수 있고 자동
재전송하지 않는다. 기존 worker 보관 동작을 완전한 graceful SDK cleanup으로 해석하지 않는다.
[C단계 보고서](../bench-results/native-node-pool-c-20261120/report.txt)에 최종 source/binary hash,
개발 controller fixture와 실제 전송 경로의 구분, 검증 로그와 정리 상태를 기록했다(local artifacts).
아래 D단계 구현은 W=16과 여러 peer의 제어/자원 검증을 확장한다.
rekey/장애·장시간 시험은 E단계, port schema 확장과 copy 최적화는 F단계다.

D단계에서 추가한 구성요소는 다음과 같다.

- node association과 pinned mTLS session은 node pair당 하나를 유지한다. 그 안에서 signed
  worker 수와 일치하는 QP bundle을 교환하고 lane `i+1`을 양단 `Wi↔Wi`에 고정한다.
  manager는 worker별 독립 SPSC mailbox에 명령을 보내며 모든 worker의 완료를 받은 후
  association의 다음 단계로 진행한다. IPsec 양방향 barrier 이전에는 어떤 QP도 활성화하지 않는다.
- worker마다 독립 raw carrier와 DPA processing owner를 만든다. worker 수가 다른 HELLO/계약,
  driver context 공유와 잘못된 owner는 거절한다. `min(worker)` 축소나 다른 worker로의 remap은 없다.
  required peer의 모든 Wi가 H2 SETTINGS/ACK까지 마쳐야 `/ready`가 성공한다.
  철회는 각 Wi의 producer gate를 먼저 닫고, 모든 reader detach와 QP fence 완료를 기다린다.
- pinned current-thread runtime은 worker 번호를 OS thread에 등록한다. `tokio::spawn`으로
  생성한 요청·body·backend task도 같은 Wi를 식별한다. Tokio task-local 번호만 사용하면
  자식 task가 기본값 0을 읽어 Wi>0의 RPC를 거절하므로, 전용 shard에서는 thread 등록을 우선한다.
  두 worker의 중첩 spawn과 다른 task-local 번호 주입을 회귀 테스트로 검증한다.
- worker의 pending peer 명령은 순환 순서로 처리한다. 고정 worker/peer/Pod 동시 RPC quota,
  송수신 admission semaphore 및 node-H2의 고정 concurrent-stream 상한은 제거했다.
  요청 dispatch queue도 RPC 수를 이유로 거절하지 않는다. 등록 참조와 stream별 상태는
  body/IO 참조가 끝날 때까지 유지하며, stream ID와 lane instance의 수명 검증은 보존한다.
  Host backend 상한은 worker당 32, body 상한은 2MiB다. 전송 buffer/credit 및 H2 byte flow
  control은 유지하며, 이 변경으로 Pod별 자원 격리나 대역폭 공정성을 보장하지 않는다.
- controller의 `--call-graph-file`은 `source-namespace/service,destination-namespace/service`
  행으로 완전한 호출 graph를 명시한다. Service selector가 일치하는 **모든 배치된 Pod**를
  사용하므로 Ready endpoint 외의 failover/rolling replica도 방향 검사에 포함된다.
  edge의 모든 source/destination node 조합을 signed node-pool 방향과 대조하고, 위반 시
  새 generation 전체를 게시하지 않는다. graph의 완전성은 운영자 입력 계약이며 traffic이나
  Linkerd 정책에서 자동 추론하지 않는다. selectorless workload group은 지원하지 않는다.
  Service/Pod가 아직 없으면 배치 집합은 비어 있어 idle peer prewarm을 막지 않는다.
  multi-worker node mode는 graph 입력을 필수로 요구하고 모든 node pair의 W가 같아야 한다.
  runtime은 graph의 endpoint membership 대신 실제 source 등록과 선택 destination의 node 방향을 검증한다.
- `peer_node_pool_multi_test`는 3-node에서 W=1/4/16, 실제 서명·pinned TLS·association과 가짜
  NIC/crypto를 사용한다. 지연된 peer bootstrap과 다른 peer의 진행, Wi별 독립 QP/byte 전달,
  모든 worker의 readiness/fence barrier, node pair당 TLS 하나, 32개 Pod 추가 전후 동일 QP 수,
  worker 불일치 거절을 검증한다. 이 시험은 실장비 RSS/처리량 측정이 아니다.

실장비 D 검증은 2-DPU/16-worker에서 source Host Pod 2개와 destination Host Pod 2개를
사용했다. 네 조합의 35,753개 RPC가 오류·재연결 없이 완료됐다. 교차 조합의 client 프로세스는
함께 시작했지만 연결 준비 시간 차이로 실제 1초 측정 구간은 겹치지 않았다. 같은 Wi/H2의
다중 Pod 공유는 확인했으나, 이 16-worker 실행만으로는 서로 다른 Pod RPC의 동시 in-flight MUX를
입증하지 못한다. 아래 별도 1-worker 시험에서 대기/완료 순서를 강제해 확인했다.
모든 caller와 destination이 Wi=0..15를 사용했으며, destination마다 Host `Accept/Read`가
16회 발생했다. Pod가 없을 때와 네 조합 처리 후 모두 양단의 QP/H2는 각각 16개,
pinned control session은 1개였다. Host backend는 destination마다 worker당 하나씩 총 32개다.
`/proc`의 affinity mask로 worker i의 CPU i 고정을 확인했으며 proxy OS thread는 22개로 유지됐다.
proxy RSS는 노드별 약 5.47GiB에서 5.56GiB로 증가했다. 이는 두 시점의 process 관측이며
최대 메모리나 peer/worker 증가율, 처리량·p99·대역폭 공정성 측정은 아니다.
[D단계 보고서](../bench-results/native-node-pool-d-20261120/report.txt)에 최종 binary/source hash와
Host 기록, 로컬 테스트 및 정리 상태를 기록했다(local artifacts). 여러 물리 peer의 자원·공정성
측정은 남아 있으며, 3-node 결과는 가짜 NIC/crypto 시험으로 구분한다.

추가 실장비 MUX 검증은 양쪽 DPU를 `DMESH_NUM_WORKERS=1`, `PROXY_CPUS=4`로 제한했다.
source Pod 2개에서 각각 다른 destination Pod로 호출하고, 먼저 도착한 RPC A를 실제 Host의
gRPC handler에서 대기시킨 동안 RPC B가 완료되는지 확인했다. 이후 A를 해제하고, 대기 역할을
바꿔 반복했다. 두 round 모두 동일한 worker 0 / lane slot 0 / instance 2에서
`open 1 → open 3 → response 3 → response 1`,
`open 5 → open 7 → response 7 → response 5` 순서를 기록했다.
총 4개 RPC의 서로 다른 64B payload와 destination 응답 식별자가 모두 일치했고 오류·재연결은
0이었다. 양단 QP/H2/control은 각각 1개로 유지됐으며, destination Host마다 `Accept/Read` 1회와
RPC 수신 2회를 확인했다. 따라서 서로 다른 Pod RPC가 같은 H2에서 겹쳐 진행되고, 먼저 완료된
응답도 올바른 caller로 DEMUX됨을 확인했다. 대용량 DATA 교차 전송·대역폭 공정성·장시간 부하
검증은 포함하지 않는다. 재현 방법은 [MUX probe](../integrations/grpc/go/cmd/channel-bench/README.md#deterministic-mux-overlap-probe),
증거는 [1-worker MUX 보고서](../bench-results/native-node-pool-mux-20261120/report.txt)에 기록했다(local artifacts).

기존 pair mode의 dmesh4 wire/arena headroom은 별도로 유지한다.

## 1. 목표와 기본 계약

| 항목 | 결정 |
|---|---|
| 물리 전송 | 최초 구현은 `rdma-write-imm` + DPA, lane마다 RC QP와 양방향 byte ring |
| D2D H2 | lane당 정확히 한 connection. Pod pair별로 추가 connection을 만들지 않음 |
| RPC 식별 | `(lane/H2 connection instance, H2 stream ID)` |
| 신원·목적지 | 최초 요청 HEADERS의 `dmesh-src`(source Pod UID)와 `dmesh-dst`(destination Pod UID + port)를 검증·복원 |
| frame 식별 | 이후 DATA/trailers/응답은 H2 instance/stream ID로 RpcBinding 조회 |
| 데이터 framing | RDMA payload는 H2 byte stream. 별도 dmesh DATA header 없음 |
| lane 배치 | source downstream의 owner Wi가 peer의 고정 lane i 사용. 양 끝 Wi ↔ Wi, RPC별 worker/lane 부하 분산 없음 |
| CPU/DPA affinity | ARM worker별 core pinning과 RDMA DPA owner 1:1. DPA owner는 모든 peer의 해당 worker QP를 관리 |
| 요청 개시 방향 | 기본 mode는 node pair별 단일 방향. 배치·discovery·failover가 반대 방향의 독립 RPC를 만들지 않도록 검증 |
| RX 처리 | 수신 lane의 ARM worker Wi가 H2 파싱·인가·목적지 DMA 전송·완료까지 담당 |
| DPA 역할 | QP/ring/CQ, WR batching·송신 완료·credit·notification 처리. H2 header/stream 파싱은 ARM 담당 |
| Host backend | Wi 소유 목적지 local H2/DMA channel 생성·재사용. Host는 새 channel을 새 Conn으로 Accept |
| 준비 시점 | 배포 시 required peer의 pinned mTLS control, baseline QP/lane, IPsec, RDMA bootstrap, D2D H2 준비 완료 |
| 장애 재시도 | transport가 미확인 application bytes를 자동 replay하지 않음 |
| 격리 | Pod별 quota와 local registration별 수명 관리, RPC별 identity/정책/취소. connection 상태·장애 범위는 lane이 공유 |

W는 node당 ARM worker 수이고 기준값은 **W=16**이다. K는 한 node pair의 **모든 worker를
합친 물리 lane 수**이며 기본 단일 요청 방향 mode에서는 **K=W=16**이다. worker당 K가 아니다.
worker i마다 같은 peer에 QP/lane 하나와 그 위의 H2 하나를 두고 양 끝 owner는 Wi ↔ Wi로 고정한다.
공유 H2의 HPACK, stream ID 할당, connection flow control, I/O는 그 endpoint의 Wi 하나가 관리한다.
최소 fixture는 W=K=1로 같은 계약을 검증하며 worker 비대칭·임의 owner remap은 기본 mode에 넣지 않는다.

### 1.1 요청 개시 방향과 lane 수

일반 H2에서는 client가 요청을 시작하고 server가 응답한다. node pair의 모든 lane은 배포에서
지정한 `request_source_node`를 H2 client, `request_destination_node`를 H2 server로 둔다.
요청 body는 client→server, 응답 body는 server→client로 같은 양방향 RC QP/H2를 사용한다.
**단일 요청 개시 방향이라는 제약은 응답의 반대 방향 전송을 금지한다는 뜻이 아니다.**

- 기준 구성: N1의 W0..W15가 각각 N2의 W0..W15와 연결된다. node pair당 RC 연결 16개,
  각 node의 QP endpoint 16개, 논리 D2D H2 connection 16개다.
- 최소 검증 W=K=1도 N1→N2 요청과 N2→N1 응답을 같은 QP/H2로 운반한다.
- 한 node는 peer N2에는 client, peer N3에는 server가 될 수 있다. mTLS control의 dial leader와
  application H2 client 역할은 별개이며 node 이름 순서로 RPC 방향을 바꾸지 않는다.
- 반대 방향 RPC를 source에서 선택하거나 destination에서 받으면 명시적으로 거절한다.
  첫 요청에서 reverse QP/H2를 생성하거나 다른 worker/node로 우회하지 않는다.
- 향후 모든 worker에서 독립적인 양방향 요청 개시를 지원하려면 별도 mode로 worker pair당
  반대 역할 lane을 추가해 K=2W=32를 사전 준비해야 한다. 이는 기본 16-lane 배치에 포함하지 않는다.
  같은 QP/lane에 H2 두 개를 올리는 방식으로 수를 맞추지 않는다.

H2 stream ID는 connection 안에서 재사용하지 않는다. HEADERS/DATA 구분과 stream ID는
표준 H2를 따른다. [HTTP/2 frame 형식·stream 식별자·요청 구성](https://www.rfc-editor.org/rfc/rfc9113.html)

### 1.2 DAG와 Pod 배치의 방향 계약

Service call graph가 DAG라는 사실만으로 node pair의 방향은 정해지지 않는다.

```text
Service graph: A → B → C
Node 1: A, C / Node 2: B
A→B는 Node 1→2, B→C는 Node 2→1이므로 단일 방향 계약 위반
```

한 edge A→B만 있어도 양 node에 A/B replica를 함께 두면 A1→B2와 A2→B1이 반대 방향을
만들 수 있다. 기본 mode의 배치 조건은 **각 node pair 사이에서 발생 가능한 모든 독립 RPC의
개시 방향이 하나로 일치한다**는 것이다. Service 위상 순서의 연속 구간별 배치는 가능한
방법이지만 배치·replica 분산의 자유도를 제한하며 DAG 자체를 그 보장의 대체물로 쓰지 않는다.

controller/deployment에는 허용 Service 호출 edge와 방향 설정의 입력·검증을 추가한다.
현재 topology의 Pod/Service 목록만으로 application call graph를 추론하지 않는다.

| 변경/경로 | 검증 계약 |
|---|---|
| 최초 배치 | 모든 허용 호출 edge와 가능한 source/destination replica의 node 조합에서 방향 일치 |
| replica 증설·재배치 | 새 replica가 기존 node pair의 반대 요청 방향을 만들지 않음 |
| discovery·failover | 현재 선택한 endpoint뿐 아니라 대체 후보까지 허용된 방향. 불가하면 명시적 실패 |
| rolling update | 구·신 replica가 공존하는 중간 상태도 검증. 반대 방향이 겹치는 revision을 활성화하지 않음 |
| 방향 변경 | 구 방향 신규 요청 중단→양쪽 drain/fence→새 역할 QP/H2 준비→새 배치 활성화. 완료 전 NotReady |

Pod/RPC가 없는 required peer에도 예약 방향을 명시해 baseline을 준비한다. 미래 호출은 그
방향 검증을 통과한 뒤 허용한다. 방향 계약은 pool revision에 결합해 양단이 확인하며 실제
discovery 선택 시에도 검사한다. 검증되지 않은 방향을 단순히 DAG라는 가정으로 허용하지 않는다.

### 1.3 Worker별 연결 경로

```text
Node A: ARM Wi                              Node B: ARM Wi
Host downstream H2 server                  destination Host backend H2 client
  → replica 선택·source 등록 검증               ↑ stream별 인가·dmesh-dst demux
  → D2D H2 client ═══ lane i / RC QP ═══ D2D H2 server
       ↓ descriptor FIFO                        ↑ RX 범위·TX 완료·credit 통지
    RDMA DPA owner i ═══════════════════ RDMA DPA owner i
```

이 경로가 i=0..15에 대해 독립적으로 존재하며 응답은 같은 경로의 역방향이다. downstream H2,
D2D H2, destination local backend H2는 각각 별도 connection이고 stream ID 공간도 별개다.
각 hop의 request handle을 RpcBinding으로 연결하며 영구적인 Pod별 1:1 connection pair를 만들지 않는다.
동일 Wi의 여러 downstream connection과 여러 목적지 backend가 peer별 D2D H2 하나를 공유한다.
ARM core 번호, 양 node의 물리 core 번호, DPA EU 번호가 같을 필요는 없다. Wi라는 논리 owner와
고정 affinity/notification 대상이 같아야 하며 active RPC의 owner는 변경하지 않는다.

## 2. 전체 구조와 관리 상태

```mermaid
flowchart LR
    A["N1: Pod A / Pod C"] --> H["Host DMA / source origin"]
    H --> S["source Wi: Linkerd replica 선택 + dmesh-src/dst 구성"]
    S --> T["고정 Wi/lane i: 단일 D2D H2 client"]
    T --> L["한 RDMA QP/lane: 여러 RPC의 H2 frames"]
    L --> D["RDMA DPA: CQ/ring → 고정 worker Wi 통지"]
    D --> W["peer Wi: 단일 H2 server / UID 복원 → stream binding / request 인가"]
    W --> B["Wi 소유 Pod B local H2/DMA channel"]
    W --> E["Wi 소유 Pod D local H2/DMA channel"]
    B --> HB["Host Accept / Conn.Read → Pod B"]
    E --> HD["Host Accept / Conn.Read → Pod D"]
```

| 상태 | key와 내용 | owner·수명 |
|---|---|---|
| Authority/discovery snapshot | node key/address, Pod UID/위치, Service/VIP/endpoint/port, 정책 의존성 | 기존 controller/authority/Linkerd. 서명·유효성 확인 후 갱신 |
| LocalRegistration | Host session/epoch, Pod UID, daemon·channel 등록 정보, nonce, 유효성 | local authority. Pod incarnation과 DMA mapping 수명에 결합 |
| SourceHostFlow | session/epoch/flow/generation → dispatcher가 배치한 Wi, 원래 downstream H2/request | Wi. 해당 Host flow의 유효 수명 |
| NodePool | cluster, node pair, security scope, 양쪽 boot/control session, 요청 개시 방향, W와 K lanes | manager. Pod와 Service보다 오래 유지 |
| NodeLane / D2D H2 registry | `(worker i, peer node, 역할·보안 호환 조건)` → QPN, 양끝 Wi/DPA owner i, RX/TX rings, SA group, H2 instance/generation·readiness | endpoint마다 Wi가 상태의 유일한 writer |
| ResolvedWorkload | Pod UID → 검증된 snapshot의 node/IP/namespace/ServiceAccount. 선택적 owner-local cache이며 snapshot 변경 시 재검증 | topology/authority가 원본, cache는 hard cap 적용. pair별 원격 등록 없음 |
| RpcBinding | H2 instance/stream ID → src/dst UID, caller identity/IP, destination port/local registration 참조, policy와 backend RPC/stream, body·취소·완료 상태 | 해당 H2 owner worker, pending/in-flight/retiring RPC 포함 |
| LocalBackend | worker, destination incarnation/address/port, 필요한 H2/identity/보안 호환 조건 → local H2/DMA channel | worker Wi. Host flow 수명과 연동 |
| InFlightBuffers | 제출 descriptor, source payload 참조, NIC/DMA 완료, RX reader 참조 | 제출/수신 owner가 완료 후 회수 |
| Budget/Dependency index | Pod별 quota·ready RPC, Pod/registration/policy → 영향 RPC/backend 참조 | owner-local hot state, manager가 제한된 예산 합산 |

H2 연결의 peer identity는 상대 DPU/node다. connection 전체를 첫 caller Pod나 첫 목적지
Pod에 결합하지 않는다. source identity와 목적지는 RPC별 binding에서 복원한다.
RpcBinding에는 복원한 caller 정보와 **실제로 선택한 destination local registration·backend**를
저장한다. UID는 Pod 객체를 식별하며 동일 Pod의 Host 재등록 generation까지 표현하지 않는다(§5.5).

## 3. 배포 시 사전 준비와 readiness

### 3.1 Required peer 준비

`required_peers`는 배포에 참여하도록 설정되고 signed topology로 허가된 모든 원격 node다.
자기 node는 제외하며 현재 Service endpoint나 Pod/RPC가 없다는 이유로 집합을 줄이지 않는다.
node별 private key와 controller 검증 공개키는 신뢰할 배포 경로로 준비한다.

1. topology feed 수신과 D2D control listener부터 시작한다. 아직 transport READY가
   아니어도 bootstrap 연결을 받아 양쪽이 서로 READY를 기다리는 교착을 막는다.
2. controller 공개키로 topology 서명과 version/rollback·유효기간을 검증한다. required node의
   key/address가 없으면 대기/NotReady이며 알 수 없는 키를 임의 신뢰하지 않는다.
3. manager가 peer마다 pinned mTLS control session을 연결한다. 작은 node 이름을 dial leader로
   정해 하나의 full-duplex control session으로 수렴하고 node key, cluster, boot/session을 확인한다.
4. 양쪽이 검증된 NodePair 방향, W/K, i↔i owner map, ARM pinning/DPA EU 배치, 보안 group과
   byte/queue cap을 확인한다. 기본 mode는 W=K=16이며 worker 수·역할이 맞지 않으면 NotReady다.
   현재 manager의 min(local, remote) 방식으로 worker를 조용히 누락시키지 않는다. QP/CQ,
   ring/MR, IPsec 상태와 제어 예산을 확보하고 QPN/PSN/GID/MTU 등을 control로 교환한다.
5. IPsec 양방향 보호와 QP 활성화 barrier를 완료한다. 보호된 RDMA bootstrap HELLO로
   ring 주소/rkey 등 carrier metadata를 교환하고 실제 carrier 동작을 확인한다.
6. lane당 H2 하나의 preface/SETTINGS 교환과 필요한 ACK를 완료한다. 지원 header/frame 크기,
   동시 RPC 수, flow-control window, server push 비활성화 등 초기 설정을 확정한다.
7. 양쪽이 모든 baseline lane의 carrier/H2 준비를 확인하면 peer READY, 해당 배포 revision의
   required peer 전체가 READY이면 node transport READY를 공개한다.

TLS 연결만 되었거나 QP 객체만 생성된 상태는 READY가 아니다. 예산이 부족하면 일부 peer를
조용히 건너뛰지 않고 배포를 NotReady로 둔다. Pod registration과 request policy-ready는
전송 준비와 별도 조건이다.

첫 RPC는 이미 READY인 lane의 H2에 stream을 연다. 첫 RPC가 TLS dial, QP/ring/MR 생성,
IPsec 설치, RDMA bootstrap 또는 D2D H2 handshake를 시작하지 않는다. RPC별 HEADERS 검증·
topology/정책 조회와 목적지 **local Host backend** 준비는 필요할 수 있으며 별도 비용으로 기록한다.
Pod pair별 원격 context 등록이나 ACK 대기는 없다.

### 3.2 유지·증설·제거

- Required peer의 baseline은 Pod 0개·RPC 0개·idle이어도 유지하며 idle eviction하지 않는다.
- 새 required node, key/address/boot 교체, transport 장애는 manager가 요청과 독립적으로
  준비·복구한다. 미준비 peer에는 신규 RPC를 허용하지 않는다.
- 기본 mode의 K=W 관계를 유지한다. worker 증설은 양단의 새 Wi/DPA owner와 peer별 lane/H2를
  먼저 준비한 뒤 dispatcher의 신규 downstream 배치 대상에 추가한다. 기존 worker의 RPC를
  backlog에 따라 새 lane으로 옮기지 않는다.
- worker 축소는 해당 Wi의 신규 downstream 배치를 막고 local flow/RPC와 peer별 lane을 drain한
  뒤 H2/carrier 참조를 정리한다. 임의 K/worker remap은 별도 배포 변경이며 자동 hot-path 기능이 아니다.
- Required 집합에서 제외된 pool은 양쪽의 pending/active/retiring RPC·binding 참조와 작업을
  확인한 뒤 grace와 drain/fence를 거쳐 제거한다. 권한 실효는 grace와 관계없이 즉시 차단한다.
- Grace와 drain timeout의 기본값은 추후 측정으로 정한다. Timeout만으로 DMA 접근 가능성이
  남은 메모리를 강제 해제하지 않으며 결과 불명은 quarantine과 예산에 남긴다.

## 4. Service discovery와 lane 선택

### 4.1 목적지 선택이 먼저다

```text
Host original destination(VIP 또는 명시적 endpoint)
  → Linkerd policy/profile/discovery와 replica 선택
  → Service + Pod UID + endpoint address/port + node 대조
  → local Pod이면 local DMA backend
  → remote Pod이면 source owner Wi의 해당 peer node 고정 client-role lane i
  → 그 lane의 공유 H2에서 새 RPC stream
```

VIP는 RDMA peer 주소나 Host listener 주소가 아니다. pool이 replica를 다시 선택하거나
수신 DPU가 VIP를 다시 load balance해 다른 node로 중계하지 않는다. 명시적 Pod endpoint는
replica LB를 생략할 수 있지만 topology/registration/권한 검증은 생략하지 않는다.

Discovery, signed topology, local registration, 정책은 독립적으로 갱신된다. revision 숫자가
같아야 한다는 조건 대신 최신 유효 snapshot에서 Service/endpoint/Pod/node 관계를 대조한다.
불일치는 bounded pending 또는 unavailable이며 managed destination을 임의 TCP로 우회하지 않는다.
명시적 외부 TCP 경로는 별도 분류하며 전체 외부 TCP를 막는 규칙으로 바꾸지 않는다.

제안 `ResolvedEndpoint`는 Service UID, namespace/name, original VIP, service port,
Pod UID/IP, endpoint port, node ID, 관련 revision을 보유한다. worker는 검증된 opaque 참조를
받으며 요청 시작과 실제 local delivery 전에 유효성을 확인한다.

### 4.2 고정 worker affinity와 두 H2 pool의 key

기존 dispatcher가 source downstream connection을 Wi에 배치하면 그 연결의 RPC는 목적지
node에 대한 **Wi 소유 고정 lane i**만 사용한다. replica 선택은 계속 request별로 수행하지만
선택된 peer 안에서 backlog에 따라 Wj의 lane을 고르지는 않는다. Wi lane이 미준비·포화 상태면
해당 요청을 bounded pending/backpressure 또는 실패로 처리한다. 다른 worker를 거치는 우회나
추가 D2D H2 생성은 없다. shared H2 encoder·HPACK·stream ID·connection window는 Wi 하나가
관리하며 다른 worker가 만든 H2 bytes를 결합하지 않는다.

| Registry/pool | 조회 기준 | 의미 |
|---|---|---|
| Source D2D H2 | `(Wi, peer node ID, H2 역할·프로토콜/보안 호환 조건)` | 여러 src/dst Pod가 쓰는 QP/lane i와 단일 H2 instance. 보안 조건은 node pool 단위 |
| Destination local backend H2 | `(Wi, destination endpoint IP:port)` + Pod UID/local registration incarnation·호환 조건 검증 | 같은 worker의 특정 Host listener로 전달하는 양방향 H2/DMA connection |
| RPC binding | `(D2D H2 instance, stream ID)` | 두 내부 header에서 복원한 caller·목적지와 원래 downstream/backend request handle 연결 |

기존 `(worker, address)` 표기에서 **D2D address는 peer node**, Host backend address는
**실제 Pod endpoint IP:port**다. D2D key에 destination Pod IP나 source PeerOrigin을 넣으면
Pod별 H2가 다시 생기므로 이 값을 RPC metadata로 옮긴다. key의 필드만 지우는 변경으로
인가를 대체하지 않으며 `dmesh-src`/`dmesh-dst`와 §5의 request별 검증을 함께 구현한다.

예를 들어 A.W7↔B.W7의 D2D H2 하나가 B.W7의 Pod X:8080과 Pod Y:9090 backend를 동시에
사용한다. X행 RPC가 여러 개여도 각 RPC는 별도 stream이고 호환되는 X backend는 재사용한다.
현재 X backend가 B.W3에만 있어도 B.W7용 backend를 생성하며 W3에 RPC를 전달하지 않는다.
정상 TX와 RX 모두 worker 간 request/body queue handoff 및 RX release gather를 만들지 않는다.

### 4.3 Service port와 fixture 범위

초기 검증은 IPv4/TCP, 단일 port, `service_port == endpoint_port`로 제한한다. VIP:80 →
Pod:8080, named/multi-port를 지원하기 전 controller와 signed schema/parser를 함께 확장한다.
Service UID, port name/number/protocol, EndpointSlice의 실제 endpoint port와 Pod UID/address를
명시한다. IP만 맞는다는 이유로 port 권한을 우회하거나 이름에서 가짜 UID를 만들지 않는다.

[native peer fixture](../bench/peer-e2e/README.md)의 direct Pod dial 결과와 VIP discovery 통합
검증은 구분한다. VIP 통합에는 Linkerd destination/policy fixture와 signed topology/registration을
함께 사용한다. 현재 측정치나 [메모리 보고서](RDMA_MEMORY_FOOTPRINT.md)를 새 설계의 실측으로
해석하지 않는다.

### 4.4 기존 intra-node 배치·backend 할당의 재사용

1. `dispatcher.c`의 `pair_restrict()`와 load/steer 기반 배치가 source downstream의 Wi를 정한다.
   이 placement용 pair key는 source workload와 원래 목적지 주소를 구분하는 로컬 배치 정보다.
   이를 Pod pair별 D2D association이나 source Service membership 검사로 사용하지 않는다.
2. Wi의 outbound stack이 replica를 고르고, topology와 방향 계약을 대조해 `(Wi, peer node)`의
   준비된 공유 H2를 가져온다. 두 내부 header를 구성하고 그 H2에 새 stream을 연다.
3. peer DPA owner i가 RX byte 범위를 peer Wi에 게시한다. Wi가 header를 복원·인가하고
   자신의 목적지 backend registry를 조회한다. DPA는 Pod별 RPC를 다른 ARM core로 분배하지 않는다.
4. backend가 없으면 기존 `request_connection(Wi, endpoint)` → `BACKEND_REQUEST` →
   `BACKEND_OPEN`을 사용한다. dispatcher의 backend owner는 `requested_worker`이므로
   같은 Wi에 publish하고 `take_on_worker()`로 가져온다. Host Accept/Read는 §7을 따른다.
5. backend request handle과 D2D stream, source downstream request handle을 연결한 상태로
   응답·취소·완료를 같은 worker 경로에 반환한다. setup/control용 mailbox는 재사용하되
   application body를 다른 worker로 넘기는 데이터 경로로 바꾸지 않는다.

현재 코드의 기반은 [dispatcher의 배치·backend 요청](../src/transport/dpu/dispatcher.c),
[worker별 backend registry](../linkerd2-proxy/linkerd/doca/src/backend.rs),
[worker별 RDMA owner 생성](../src/transport/peer/peer_node.c),
[manager의 i↔i lane 제안](../src/transport/peer/peer_manager.c)이다. 현재 manager/transport의
Pod pair 기반 admission과 source별 remote H2 pool은 node 단위 공유로 바꿔야 하므로 기존
affinity 코드가 있다는 사실을 shared pool 구현 완료로 해석하지 않는다.

## 5. RPC별 HEADERS와 request authorization

### 5.1 `dmesh-src` / `dmesh-dst` wire 계약

각 RPC의 **최초 요청 header block**에 아래 두 일반 HTTP header field를 정확히 하나씩 넣는다.
기존 `:authority`, `:method`, `:path`, `:scheme`은 이 metadata를 전달하기 위해 변경하지 않는다.
명시적 Linkerd route/gateway rewrite는 기존 정책에 따르되 선택된 endpoint는 별도로 유지한다.

| Field | Base64url 이전 값 | Header value |
|---|---|---|
| `dmesh-src` | source Pod의 Kubernetes `metadata.uid` UUID 16B | padding 없는 canonical Base64url 22 ASCII bytes |
| `dmesh-dst` | destination Pod UID 16B + 실제 endpoint port의 network byte order uint16 2B | padding 없는 canonical Base64url 24 ASCII bytes |

UUID는 canonical UUID 문자열의 16진수 쌍을 순서대로 16B로 변환한다. 해시나 node-local
interned ID가 아니며 원래 36자 UID로 무손실 복원한다. native 구조체의 padding이나
플랫폼별 GUID endian 표현을 wire에 복사하지 않는다. Port는 Service port가 아니라 source
Linkerd가 선택한 backend endpoint port이며 0을 거절한다.

논리 payload는 총 34B, 두 header value의 합은 HPACK 전 46B다. field 이름, HPACK 표현 및
H2 frame overhead는 별도다. 임의 바이너리에는 NUL/CR/LF가 포함될 수 있으므로 일반 HTTP
header value로 직접 전달하지 않는다. [HTTP/2 field 유효성](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.2.1)

```text
dmesh-src = base64url_no_pad(src_uuid[16])
dmesh-dst = base64url_no_pad(dst_uuid[16] || dst_endpoint_port_be[2])
```

새 wire mode는 이 형식을 명시하며 Pod pair별 `CONTEXT_REGISTER`/`CONTEXT_ACK`, context ID
할당·등록 cache·등록 ACK 대기를 두지 않는다. node control/QP/H2 readiness는 여전히 필요하다.
의미상 두 field는 매 RPC에 존재해야 하며 HPACK index로 압축되었어도 decoder가 같은 값을
복원해야 한다. HEADERS가 CONTINUATION으로 나뉘면 완전한 header block을 기준으로 처리한다.

### 5.2 Source 검증과 destination의 workload 복원

Source DPU는 Host DMA flow의 **검증된 유효 local registration**에서 source UID를 얻는다.
application이 보낸 `dmesh-src`/`dmesh-dst`의 모든 사본을 제거하고 trusted 값으로 덮어쓴다.
destination UID/port는 §4의 replica 선택 결과와 signed topology를 대조해 결정한다. 전송 직전
source registration과 선택 endpoint의 유효성을 다시 확인한다.

수신 lane owner Wi는 다음 순서로 요청을 처리한다.

1. 두 field의 누락·중복·길이·문자 집합·padding·canonical encoding·decoded 크기와 port 범위를
   검사한다. comma로 합쳐진 값이나 잘못된 Base64url을 허용하지 않는다.
2. 검증된 topology에서 source UID를 조회하고 그 Pod의 node가 **이 pool의 인증된 peer node**와
   일치하는지 확인한다. namespace·ServiceAccount·Pod IP를 복원하고 mesh trust domain 설정으로
   Linkerd client identity를 만든다. 임의 application header나 peer node identity로 caller를 대체하지 않는다.
3. destination UID의 배치가 로컬 node인지 확인하고 현재 유효한 local Pod registration, IP와
   요청 port의 listener를 찾는다. 같은 IP의 다른 UID나 다른 node로 fallback하지 않는다.
4. destination policy의 readiness/freshness, source IP network 조건, caller identity와 실제 요청의
   method/path/headers에 대한 L7 authorization·rate limit 및 resource budget을 적용한다.
5. 승인한 요청만 Wi 소유 local H2/DMA backend로 전달한다. `dmesh-src`/`dmesh-dst`는 추출 후
   trusted request metadata로 보관하고 Host/application에 보내기 전에 제거한다. 거절된 RPC도
   shared H2의 HPACK/parser와 다른 stream을 손상시키지 않고 body budget 안에서 종료한다.

source DPU가 자신에게 등록된 Pod를 대표하는 신뢰 모델이다. UID와 placement의 일치만으로
caller 인증이 완성되는 것은 아니며 source의 등록 검증과 인증된 node 전송 경로가 전제다.
침해된 source DPU가 자신에게 배치된 다른 Pod를 사칭하는 것을 이 header만으로 막지는 않는다.

Source Service 이름/assertion과 기존 Pod pair OPEN의 source Service membership 검사는 이
shared mode의 admission 조건에서 제거한다. Source identity는 topology의 Pod 정보에서
복원하므로 source가 ready Service endpoint인지 요구하지 않는다. 목적지 Service의 discovery와
endpoint 선택 검증은 §4대로 source에서 수행하며 이 제거와 별개다.

### 5.3 Stream binding과 목적지 local H2 demux

```text
공유 lane L0 / H2 connection H0
  HEADERS stream=1, dmesh-src=A, dmesh-dst=(B,8080) → binding H0/1 → Wi의 B:8080 backend
  HEADERS stream=3, dmesh-src=C, dmesh-dst=(D,9090) → binding H0/3 → Wi의 D:9090 backend
  DATA    stream=1                              → H0/1의 backend request/stream
  DATA    stream=3                              → H0/3의 backend request/stream
  HEADERS stream=5, dmesh-src=A, dmesh-dst=(B,8080) → 별도 RPC H0/5, 호환 B backend 재사용
```

예시의 A/B/C/D는 UID의 축약 표기이며 실제 wire 값은 §5.1의 Base64url이다. UID pair가 같아도
동시 RPC가 있으므로 **RPC key는 `(H2 connection instance, stream ID)`**다. 표준 9B H2 frame
header나 DATA 앞에 새 metadata를 추가하지 않는다. RPC별 HEADERS에서 binding을 만들고
이후 DATA/trailers/RST_STREAM/응답은 이 binding을 사용한다. 응답과 trailers에는 두 내부
field를 다시 요구하지 않으며 identity/destination을 바꾸는 추가 field는 허용하지 않는다.
stream 0의 SETTINGS/PING 등은 connection 제어로 처리한다.

Destination endpoint는 `dmesh-dst`에서 복원한 UID/IP/port로 고정한다. 수신 측이 `:authority`나
VIP를 사용해 Service replica를 재선택하거나 다른 node로 중계하지 않는다. Wi의 호환 backend가
없으면 §7의 기존 worker별 backend 수요/생성 경로를 이용하고 bounded pending 안에서 대기한다.
D2D stream ID와 Host-facing H2 stream ID는 별개이며 backend request handle이 양쪽 응답·body·
취소를 연결한다. Source도 원래 downstream request와 D2D stream의 관계를 보관한다.

현재 `DmeshTarget`/`serve_flow()`의 connection-wide source/destination과 `FusedHttpPolicy`의
고정 client/TLS metadata를 공유 H2 전체에 적용하지 않는다. stream별로 복원한 caller IP와
identity, destination local registration 및 policy를 request extension/adapter로 전달한다.
Host backend 재사용 시에도 각 RPC의 origin과 필요한 identity metadata를 유지하고 첫 caller의
identity로 다른 RPC를 덮어쓰지 않는다. D2D connection의 node 인증은 이 request 인가를 대체하지 않는다.

### 5.4 HPACK dynamic indexing과 메모리

두 field를 분리해 source UID와 destination UID/port를 독립적으로 재사용한다. S개 source와
D개 destination, P개 port가 모두 조합된다면 서로 다른 값의 수는 한 pair header의 최대
`S×D×P` 대신 `S + D×P`다. 실제 entry 수·hit율은 접근 패턴과 encoder indexing 정책에 따른다.
별도 pair context table을 만들거나 HPACK index를 안정적인 context ID로 사용하지 않는다.

HPACK table 크기는 `name bytes + value bytes + 32`로 계산된다. `dmesh-src` entry는
`9+22+32=63B`, `dmesh-dst` entry는 `9+24+32=65B`다. 예를 들어 source 16개와 destination
16개가 단일 port로 통신하면 두 field의 모든 서로 다른 값은 `16×63 + 16×65 = 2,048B`를
차지한다. 다른 HTTP header와 구현체 overhead는 별도다. [HPACK table 크기·eviction](https://www.rfc-editor.org/rfc/rfc7541.html#section-4)

table은 H2 connection별·방향별로 독립적이며 encoder/decoder 상태가 존재한다. node pool의
K개 lane 사이에서 공유하지 않는다. SETTINGS_HEADER_TABLE_SIZE와 encoder의 실제 cap을
명시하고 자동으로 모든 Pod 조합을 보관할 만큼 키우지 않는다. 신규 entry는 오래된 entry를
evict할 수 있으므로 indexing 허용과 무관하게 literal 전송도 정상 동작해야 한다. 허용된
indexing은 기존 h2/HPACK 경로를 사용하며 실제 encoder의 삽입 정책과 hit율을 검증한다.

HPACK entry hit는 인가 성공 cache가 아니다. 매 RPC에 복원된 UID와 최신 권한을 검증한다.
entry eviction이나 table size 변경은 active RpcBinding을 제거하지 않으며 H2 connection이
재생성되면 이전 index를 재사용하지 않는다. table churn·다른 header의 eviction·literal bytes를
측정하고, header list와 동시 pending 요청에도 hard cap을 적용한다.

### 5.5 Registration·정책 변경과 보장 범위

Source는 로컬 Host registration이 철회되면 그 등록의 신규 post를 차단하고 관련 RPC를 취소한다.
Destination은 자신이 관측한 Pod 배치/삭제, local registration·정책 철회를 dependency index로
관련 RPC/backend에 반영하고 신규 delivery를 차단한다. topology miss나 정책 미준비는 bounded
pending 또는 명시적 실패이며 topology를 무시한 IP/TCP fallback은 없다.

Pod UID는 Pod 재생성을 구분하지만 **같은 Pod의 Host session/daemon 재시작·재등록 generation은
구분하지 않는다.** UID-only wire에서 원격 registration nonce/generation과 그 철회 시점을
destination이 즉시 안다고 주장하지 않는다. Source gate 이전에 이미 전송된 bytes를 소급 회수할
수도 없다. 동일 UID의 remote incarnation별 철회/fencing이 필요하면 별도의 검증된 generation·
revocation feed 등의 계약을 추가해야 하며, 현재 34B 형식의 기본 보장으로 포함하지 않는다.
Destination에서 이미 선택한 local registration·DMA mapping은 참조로 고정하고 폐기 후 같은
UID/IP의 새 mapping으로 기존 RpcBinding을 자동 재연결하지 않는다.

## 6. RDMA TX/RX와 고정 worker 처리

### 6.1 RDMA payload와 batching

한 lane의 TX ring에는 그 H2 connection의 순서 있는 bytes만 넣는다. H2 encoder는 여러 RPC의
frames를 교차 배치할 수 있고 RDMA WRITE batch 하나가 여러 RPC의 frames를 포함할 수 있다.
반대로 한 H2 frame/header/body가 여러 WR·IMM batch·ring wrap에 걸쳐 잘릴 수도 있다.
WR 경계와 RPC/frame 경계를 맞추지 않는다. receiver H2 decoder가 증가분을 순서대로 소비한다.

WRITE_WITH_IMM의 4B immediate는 ring counter 관리에 계속 사용하며 workload metadata나 descriptor 목록을
싣지 않는다. notification이 게시한 누적 tail과 이전 tail의 차이로 새 byte 범위를 얻는다.
CQE의 received-bytes를 여러 선행 WRITE의 합으로 사용하지 않는다. wrap 복원은 ring capacity와
허용 in-flight 범위로 모호하지 않게 제한한다. credit-only notification과 DATA publication도 구분한다.

DPA는 QPN → lane을 찾아 RX/TX counter와 완료 상태를 갱신하고 해당 owner Wi를 통지한다.
H2 frame나 workload header를 파싱하지 않는다. descriptor consumed는 source payload의 NIC 송신 완료와
구분하며 기존 WR batch fence/완료 ID 방식의 source lifetime 보장은 유지한다.

#### 6.1.1 WRITE buffer의 64B header headroom 제거

**Shared H2 WRITE 경로에서는 dmesh header를 위해 비워 두던 64B headroom도 제거한다.**
기존 [arena 설정](../src/transport/peer/peer_config.h)의 `PEER_ARENA_HEADROOM=64` 같은
예약량은 실제 wire header 길이와 별개다. wire에서 header를 없애는 것만으로 allocator와
descriptor에 남은 앞쪽 예약 공간까지 자동으로 없어지는 것은 아니므로 함께 수정한다.

- Arena/chunk/batch의 H2 bytes 시작 주소를 그대로 WRITE source로 사용한다. header용으로
  시작 주소를 64B 뒤로 밀거나 payload 앞을 가리키는 `tx_header`를 요구하지 않는다.
  [peer_carrier.h](../src/transport/peer/peer_carrier.h)의 payload/lease·등록 영역 검증도 shared H2
  경로에서는 H2 bytes의 주소·길이·유효 범위와 참조만 검사하도록 변경한다.
- H2 bytes가 `p`에서 N bytes라면 ARM SGE와 DPA descriptor는 `source=p, bytes=N`으로
  제출한다. N에는 표준 H2 frame header와 전송할 body가 모두 포함되며 dmesh header나
  빈 prefix 길이를 더하지 않는다. buffer 앞에 별도 header를 encode/copy하는 처리도 제거한다.
- Arena allocator와 H2 encoder의 writable slice, usable capacity, batch 한도, retain/release
  범위 및 ARM→DPA 전달 주소·길이를 함께 갱신한다. registered region 시작 주소부터 H2 bytes가
  있어도 유효해야 하며 앞쪽 header 공간을 검사하려고 주소를 빼거나 underflow시키지 않는다.
- WRITE 목적지 offset, 누적 TX/RX tail/head, immediate counter, source hold/완료 byte 회계는
  **실제로 게시한 H2 bytes**만 센다. 예약 headroom이나 내부 alignment padding을 전송하거나
  수신 가능 bytes로 공개하지 않는다. ring wrap은 WRITE 분할/연속 mapping으로 처리하며
  H2 byte stream 중간에 padding이나 별도 wrap marker를 끼우지 않는다.
- RX에서 dmesh header 크기를 건너뛰거나 그 header의 length를 파싱하던 처리를 제거한다.
  published range의 첫 byte부터 H2 decoder에 전달한다. 정상적인 1~3B 조각도 다음 조각과
  이어 처리해야 하므로 ARM/DPA의 최소 DATA 길이·header 포함 최대 길이 검사를 재검토한다.
  길이 0인 credit/control notification은 기존 구분을 유지한다.
- Header 길이에서 유도한 buffer/완료 queue cap과 나눗셈도 명시적인 byte/작업 cap으로 바꾼다.
  공용 header 상수를 단순히 0으로 치환해 0 나눗셈이나 무제한 admission이 생기게 하지 않는다.
  WRITE 구현, completion helper, arena/lease API와 ARM/device layout을 함께 검증한다.
- DMA/cache-line 정렬과 등록 메모리 수명은 유지하되 header headroom과 별도로 계산한다.
  Bootstrap HELLO/scratch 및 TLS control header는 데이터 buffer의 headroom과 다른 자원이므로
  이 변경 대상으로 일괄 제거하지 않는다.

#### 6.1.2 DATA delta 제거와 64B descriptor 계약

**DATA의 `data.delta`는 제거하되 모든 descriptor의 64B 크기·64B 정렬은 유지한다.**
기존 이 필드는 byte 증가량이 아니라 ARM이 계산한 전송 후 누적 byte end였다. DPA가 이미
QP별 `tx_tail`과 순서 있는 DATA 요청의 `bytes`를 보유하므로 이를 반복 전달하지 않는다.

```text
WRITE 목적지 = remote_base + (tx_tail % remote_capacity)
다음 누적 위치 = tx_tail + bytes
```

DPA는 길이, remote credit, overflow, 요청 순서와 logical DATA ID를 검증한 뒤 전송을
수락하며 누적 위치를 갱신한다. ARM이 보낸 end와의 중복 비교는 제거한다. `src + bytes`는
source 메모리 끝 주소이므로 QP 누적 위치와 구분한다. ARM의 local hold/완료 byte 회계에
필요한 end는 유지할 수 있지만 DATA descriptor로 DPA에 반복 전달하지 않는다.

- ARM producer와 DPA consumer의 cacheline 격리를 위해 **모든 entry의 크기·정렬·stride를
  64B로 고정**한다. I/O/lifecycle FIFO와 DPA pending 저장소는 동일한 `wim_request`를 사용하며
  이웃 descriptor가 한 cacheline을 공유하지 않는다. 필드 제거 후 남은 공간은 예약 영역으로 유지한다.
- 공통 header는 `producer_tail`/`sequence`, QPN/generation, `type`, lane과 예약 영역으로 구성한다.
  `producer_tail`은 각 descriptor에 저장하는 해당 FIFO의 누적 publication tail이다. ARM이 마지막에
  release-store하고 DPA가 다음 consumer head와 대조하며, `sequence`는 QP별 명령 순서/제어 완료를 식별한다.
  `type`에 따라 DATA는 `data`(source/key/ID/bytes), RECEIVE/SEND_BOOT은 `buffer`,
  CONFIGURE는 `config`(remote base/key/capacity), HEAD는 `credit`, lifecycle은 `control` union을
  사용한다. REMOVE의 `control.data_fence`와 기존 FIFO 순서·stale binding·payload lifetime 검증을 유지한다.
- `WIM_HEAD`의 기존 `data.delta`는 반환할 RX credit byte 수로 의미가 다르다. 이 값은 별도의
  명시적 credit/control 필드로 유지하며 DATA delta 제거와 함께 삭제하지 않는다. IMM 누적 counter와
  수신 tail 차이 계산도 유지한다.
- ARM producer와 DPA consumer의 ABI/layout, ring 할당·index/stride, descriptor 복사와 publication,
  pending 저장소, batch/fence 및 layout test를 함께 갱신한다. cacheline 격리와 함께 release-published
  producer_tail, consumer credit 이후 slot 재사용 규칙을 유지해 부분 공개·덮어쓰기·잘못된 참조 회수를 막는다.

### 6.2 RX run-to-completion 소유권

```text
RX CQE → DPA의 QPN/lane lookup → Wi 통지
  → Wi의 H2 decoder → 최초 HEADERS의 dmesh-src/dst 검증·복원 / 이후 stream binding lookup
  → request별 인가·목적지 endpoint 고정
  → Wi 소유 목적지 local H2/DMA channel 제출
  → Wi에서 비동기 DMA 완료와 buffer 참조 회수
```

Wi는 다른 ARM worker에게 RPC를 dispatch하거나 그 worker의 channel로 전달하지 않는다.
하나의 RDMA batch에 여러 Pod pair가 섞여도 DPA의 통지 대상은 그 lane의 Wi 하나다.
이는 대상 worker의 수가 하나라는 뜻이며 모든 WR마다 정확히 한 번만 깨운다는 뜻은 아니다.
통지는 batch/coalescing할 수 있고 DPA의 다른 lane은 각자의 owner에게 통지한다.

Wi가 끝까지 담당한다는 것은 DMA 완료를 기다리며 CPU를 점유한다는 뜻이 아니다. H2 parser,
정책, backend setup, DMA 완료를 async하게 진행하면서 같은 worker가 상태 소유권을 유지한다.
RDMA 처리 DPA context와 Host DMA 처리 DPA thread의 자원 상한은 별도로 계산한다.
Host application의 accept/EQ/thread 배치는 이 DPU worker 고정 규칙과 별개다.

W=16 배치에서는 각 ARM worker를 별도 ARM core에 pin하고 RDMA DPA owner도 worker별로
고정한다. descriptor FIFO는 Wi가 producer, DPA owner i가 consumer인 소유권을 유지한다.
owner i는 해당 peer QP의 TX 제출·CQ/ring/credit을 진행하고 RX 범위와 TX 완료를 Wi로 전달한다.
반대 node도 동일한 i↔i mapping을 사용한다. dispatcher/control·backend setup 알림은 허용하지만
정상 RPC body/완료를 Wj로 전달해 처리하게 하지는 않는다. 실제 affinity는 시작 receipt로 확인한다.

### 6.3 RX buffer lifetime

- H2 decoder, request body 또는 DMA가 RX ring 원본을 참조하면 Wi가 그 참조를 유지한다.
  필요한 local DMA 완료/reader 해제 전에 carrier 공간을 반환하지 않는다.
- 순차 byte ring의 반환 head는 참조 없는 **연속 prefix**까지만 이동한다. 나중 RPC가
  먼저 끝났다고 그 이전의 미완료 범위를 건너뛰지 않는다.
- 별도 Wi 소유 staging으로 옮겼다면 원본 참조가 없어진 뒤 RX 공간을 반환하고 staging은
  local consumer/DMA 완료 후 회수한다. body 조각 단위로 처리하며 full RPC buffering은 하지 않는다.
- 기본은 불필요한 ARM copy를 줄이는 방식으로 시작하되, 느린 backend가 ring 회수를 막는
  정도와 staging copy의 cycles/byte를 측정해 bounded staging 정책을 정한다.
- 여러 ARM worker의 참조 해제를 gather하지 않는다. Wi 내부에서도 DMA/reader가 읽는
  메모리를 조기 재사용하지 않도록 완료/취소/fence는 필요하다.

### 6.4 DPA owner와 peer별 QP의 관계

**1:1 mapping은 ARM Wi ↔ RDMA DPA owner i와 peer별 QP i ↔ D2D H2 i에 적용한다.**
여러 peer가 있으면 DPA owner i 하나가 peer별 QP 하나씩을 관리한다. peer마다 별도 DPA
processing thread를 생성하지 않는다. 다른 QP의 counter·credit·pending completion을 섞지 않고
동일 owner 내에서도 peer별 진행 예산을 두어 한 peer의 backlog가 나머지를 독점하지 않게 한다.

현재 [peer_dpa_owner.c](../src/transport/peer/peer_dpa_owner.c)는 processing thread뿐 아니라
동일 EU affinity의 yield helper thread도 생성한다. 따라서 현재 구현을 재사용하면 W=16은
RDMA processing owner 16개와 helper 16개, 총 SDK thread 객체 32개를 뜻한다. native Host DMA의
mux/reverse DPA thread와 SDK/runtime 자원은 여기에 별도로 더한다. helper를 향후 제거·변경하면
측정 receipt와 자원식을 함께 갱신하며 owner 수만으로 실제 thread 사용량을 보고하지 않는다.

현재 `peer_node_new()`의 EU 선택은 `first_eu + i`다. 예를 들어 first_eu=32, W=16이면
RDMA owner의 EU는 32..47이며 ARM의 물리 core 번호와 일치시킬 필요는 없다. shared DPA runtime의
native DMA/mux/reverse 배치와 충돌하지 않는지, EU/thread/notification cap이 충분한지 검증한다.

## 7. 목적지 Host backend 생성과 Accept/Read

목적지 local backend는 DPU와 Host 사이의 양방향 H2/DMA connection이다. 요청은 DPU→Host
(D2H), 응답은 Host→DPU(H2D)로 흐르며 `dmesh-dst`가 이 target backend를 선택한다.
D2D transport READY는 모든 Pod의 local DMA channel까지 준비했다는 뜻은 아니다.
Wi에 Pod B용 호환 backend가 없다면 Wi가 생성을 요청하고 Host와 DPU가 함께 설정한다.

### 7.1 새 channel의 생성 순서

1. **Listener 등록:** B의 native transport가 Host control session에서 서비스 listener를 등록한다.
   gRPC server는 `Listener.Accept()`로 새 연결을 기다린다. signed topology만으로 live listener를
   대신하지 않는다.
2. **Backend 수요:** Wi가 dispatcher에 B의 endpoint와 자신의 worker ID를 전달한다. dispatcher는
   listener의 Host session으로 `BACKEND_REQUEST(worker=Wi, token=T)`를 보낸다. 같은 유효
   backend의 생성 중 요청은 합치며 다른 worker X의 backend로 RPC를 보내지 않는다.
3. **Host 준비:** control callback은 요청을 보관하고 Host native transport progress가 빈 flow slot과
   등록된 RX/TX 영역의 사용 범위를 준비한다. Host가 worker/token을 담은 `BACKEND_OPEN`으로
   응답한다. 등록된 영역의 slot 예약과 새로운 메모리 할당을 구분한다.
4. **DMA 준비:** dispatcher가 session/listener/token/Wi를 검증하고 flow를 Wi에 배치한다. 양쪽이
   메모리 metadata, DMA 설정과 READY를 완료한 뒤 Wi의 registry에 backend `DmeshIo`를 publish한다.
5. **Local H2 시작:** Wi의 HTTP client가 새 DMA channel 위에서 목적지용 local H2를 시작한다.
   Host core는 첫 수신 bytes로 pending connection을 만들고 accept queue에 넣는다. 첫 bytes는
   H2 preface일 수 있으며 DMA READY와 application-level Accept는 서로 다른 시점이다.
6. **Accept 후 Read:** native `dmesh_accept()`가 pending 연결에 handle/EQ를 연결한다. Go integration은
   새 `Conn`을 listener pending queue에 넣고 `Listener.Accept()`가 이를 반환한다. gRPC runtime이
   해당 `Conn.Read()`에서 local H2 bytes를 읽고 RPC handler를 호출한다.

```mermaid
sequenceDiagram
    participant W as DPU ARM worker Wi
    participant D as Dispatcher/control
    participant H as Host native transport
    participant G as Pod B gRPC runtime
    G->>H: Listener 준비 / Accept 대기
    W->>D: B용 backend 요청
    D->>H: BACKEND_REQUEST(Wi,T)
    H->>D: BACKEND_OPEN(Wi,T) + metadata
    D->>W: Wi에 flow 배치
    W-->>H: DMA 설정 / metadata / READY
    Note over W: backend DmeshIo publication
    W->>H: local H2 preface / request bytes (DMA)
    H->>H: 새 pending connection / accept queue
    H-->>G: Accept() → Conn B1
    G->>H: B1.Read()
    H-->>G: 해당 channel의 H2 bytes
```

Host가 DMA 주소/rkey를 application에 알려 application이 직접 읽게 하는 방식이 아니다.
현재 native transport가 설정과 연결 publication을 담당한다. 일반 커널 TCP FD의 `read()`가
DMA buffer를 자동으로 읽는 것으로 해석하지 않는다.

### 7.2 기존 연결과의 분리·재사용

이미 `B0.Read()`가 기다리고 있으면 계속 B0의 데이터만 읽는다. 새 channel은 B1이라는
새 Conn으로 Accept하며 B0의 byte stream이나 FD mapping을 교체하지 않는다.
Server runtime의 accept loop가 새 연결을 받고 각 연결의 reader를 관리한다.

Backend key에는 최소 Wi, destination Pod UID/registration incarnation, endpoint port, 필요한
H2/identity/보안 호환 조건을 포함한다. 현재 `(worker, address)` 조회에는 incarnation 검증을
결합해야 한다. Pod pair가 새로 생겼다는 이유로 매번 새 channel을 만들지 않고 호환되는
RPC들은 기존 Wi 소유 local H2/backend를 재사용한다.

Setup 중인 RPC는 제한된 headers/body budget과 deadline 안에서 대기한다. Wi는 다른 RPC와
완료 처리를 계속 진행한다. listener 부재, slot/buffer 부족, 거부, timeout은 명시적 실패로
돌려주며 무제한 pending이나 managed TCP fallback을 만들지 않는다.

### 7.3 현재 재사용할 기반

| 코드 | 역할 |
|---|---|
| [dispatcher.c](../src/transport/dpu/dispatcher.c), `dmesh_dispatch_backend_request()`, `flush_listeners()` | worker별 backend 수요와 BACKEND_REQUEST |
| [host/channel.c](../src/transport/host/channel.c), callback와 `conn_open()` | Host 요청 보관과 BACKEND_OPEN |
| [carrier.c](../src/core/carrier.c), `backend_progress()`, `slot_open_mode()` | Host flow slot과 DMA 영역 준비 |
| [backend.rs](../linkerd2-proxy/linkerd/doca/src/backend.rs), publication와 `take_on_worker()` | Wi 소유 목적지 DmeshIo 공급 |
| [dmesh_core.c](../src/core/dmesh_core.c), `rx_deliver_desc()`, `dmesh_accept()` | 첫 수신 → pending connection → accept handle |
| [Go dmesh.go](../integrations/grpc/go/dmesh.go), `transport.dispatch()`, `Listener.Accept()`, `Conn.Read()` | gRPC 연결 publication과 연결별 읽기 |

이 기반의 존재가 shared D2D H2의 dmesh-src/dst·RPC별 demux 구현을 뜻하지는 않는다.

## 8. Topology 변경별 갱신 범위

**Topology version 증가와 pool instance 교체는 별개다.** 서명을 검증하고 이전 snapshot과
실제 변경 항목을 비교한 뒤 그 항목에 의존하는 상태만 갱신한다.

| 변경 | 논리 상태의 갱신 | mTLS/QP/lane H2 처리 |
|---|---|---|
| Service 생성·삭제·VIP/port·endpoint 구성 변경 | discovery/Service index, 관련 request 권한·신규 선택, 필요시 기존 RPC drain/revoke | 유효한 기존 pool/lane/H2 유지 |
| Pod 생성·삭제·registration 교체 | Pod 위치/조회 cache·등록과 관련 RPC/backend | 무관 lane/H2와 다른 Pod 유지 |
| required node 추가 | node binding/readiness | 해당 peer의 control·baseline lane/H2 선행 준비 |
| node 제거·권한 실효 | 신규 요청/post/delivery 차단, 관련 RPC 종료 | 해당 peer만 drain/fence 후 제거 |
| node key/address/boot 교체·control 재연결 | 해당 peer 인증과 pool instance 재설정 | 이전 instance 차단·정리 후 새 pool 준비 |
| NodePair 요청 방향·worker 수 변경 | 배치/discovery admission 중단, 변경 전후 방향 검증과 관련 flow/RPC drain | 양단 mapping·역할 revision 확인 후 해당 peer lane/H2 준비, 자동 remap 없음 |
| lane 장애·H2 connection 오류 | 그 lane의 RPC 실패, 관련 backend/RX 참조 정리 | 해당 lane 재구성, 다른 lane 유지 |
| 정책 변경 | dependency에 따라 workload cache/RPC 재검증·차단 | 전송 상태 자체가 유효하면 유지 |

### 8.1 Pod들은 그대로이고 Service endpoint만 교체

```text
변경 전: catalog → Pod X(uid=x1, node N2)
변경 후: catalog → Pod Y(uid=y1, node N3)
전후 모두 X와 Y의 UID/node/registration은 그대로다.
```

1. Service selector/EndpointSlice 변경을 discovery와 signed Service endpoint index에 반영한다.
2. 새 RPC는 Y를 선택하고 source UID와 Y의 UID/endpoint port를 dmesh-src/dst에 넣어
   기존 N1↔N3 lane H2에 새 stream을 연다. 원격 context 등록·ACK는 없다.
3. 기존 X행 RpcBinding의 목적지를 Y로 덮어쓰지 않는다. 단순 endpoint readiness 철회는 기존
   RPC의 유지/drain 정책과 구분하고, 권한 철회라면 해당 요청을 차단한다.
4. N1↔N2와 N1↔N3의 control, QP, lane H2는 모두 유지한다. N2가 required peer이면 X행 RPC가
   사라져도 baseline을 제거하지 않는다.

### 8.2 Pod가 다른 node에서 재생성

```text
변경 전: Pod X (uid=x1, node N2)
변경 후: Pod X′(uid=x2, node N3)
```

이는 동일 Pod의 live 이동이 아니라 새 UID의 Pod 생성이다.
[Kubernetes Pod 수명](https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/)

1. x1의 endpoint/registration을 철회하고 관련 workload cache/RPC/backend만 정리한다. 같은 이름/IP가
   재사용되어도 기존 binding을 x2의 DMA mapping에 연결하지 않는다.
2. x2의 topology placement, 새 Host registration/listener, endpoint와 정책이 일치할 때 승인한다.
3. 새 RPC는 dmesh-dst에 x2 UID와 선택 port를 넣고 기존 N1↔N3 lane H2를 사용한다.
   Destination은 x2의 유효한 local registration을 확인하고 필요한 local backend를 생성한다.
4. 이전 mapping은 DMA/reader 참조와 close fence 후 반환한다. N2가 required peer이면 Pod 0개여도
   그 baseline을 유지한다.

Service 하나가 추가되어 topology version만 올라가면 유효한 TLS/QP/H2를 재생성하지 않는다.
반대로 version이 그대로여도 control HELLO/연결에서 boot 교체가 관측되면 이전 instance를
재사용하지 않는다. workload cache/RpcBinding과 local backend의 dependency도 그 변경 범위에
맞춰 처리한다. 같은 UID의 remote 재등록은 topology만으로 구분되지 않는다는 §5.5의 한계를 유지한다.

## 9. Flow control·공정성·완료와 메모리

### 9.1 서로 다른 제한과 완료 의미

| 상태 | 제한/완료 의미 |
|---|---|
| SQ/RQ/CQ·descriptor·batch fence | NIC/DPA가 허용하는 outstanding 작업 수. RPC 수와 동일하지 않음 |
| RDMA carrier credit | RX ring에서 안전하게 재사용 가능한 연속 bytes |
| H2 connection/stream window | 공유 connection과 개별 RPC body의 송수신 진행 허용량 |
| RPC/Pod admission | 동시 요청, pending workload/policy 조회·backend, retained bytes와 staging 예산 |
| local DMA 완료 | 해당 DMA가 source buffer를 더 이상 읽지 않는 시점 |
| Host/app 소비 | Host transport 또는 application이 실제 읽고 처리한 시점. DMA 완료와 다름 |
| RPC 결과 | 응답 headers/body/trailers 또는 명시적 실패. 버퍼 회수와 별개 |

H2 WINDOW_UPDATE나 RDMA credit을 application 처리 성공 ACK로 해석하지 않는다. source TX payload는
NIC 완료 전에 해제하지 않고, local DMA source는 DMA 완료 전에 해제하지 않는다. application의
정확한 delivery/processing ACK를 요구한다면 별도 계약으로 정의하고 이 설계의 기본 보장으로
주장하지 않는다. 자동 replay로 성공 여부가 불명확한 RPC를 중복 실행하지 않는다.

### 9.2 공정성과 backpressure

worker 간 부하 분산 단위는 기본적으로 **source downstream connection**이다. 하나의 downstream
H2에 RPC가 몰리면 그 연결의 Wi와 peer lane i가 병목이 될 수 있으며 다른 worker의 lane이
idle이어도 해당 RPC를 자동 분산하지 않는다. 기존 connection scale-out과 drain/GOAWAY 후
재연결·steer를 재사용해 새로운 downstream connection을 다른 worker에 배치한다. active RPC의
worker·stream을 이동시키거나 재연결을 근거로 결과 불명 요청을 자동 replay하지 않는다.
RPC별 lane 선택과 cross-worker handoff는 이 기본 mode의 부하 분산 해법에 포함하지 않는다.

H2 owner는 Pod별 ready RPC와 bounded byte/frame quantum으로 DATA를 스케줄링하고 control 진행
예산을 확보한다. 동시 RPC 수에 대한 별도 Pod/peer quota와 고정 node-H2 stream 상한은 두지 않는다.
SQ·connection window·buffer credit에 따른 byte 단위 backpressure는 계속 적용된다.

느린 RPC의 stream window를 제한하되 다른 RPC가 connection window를 사용할 수 있게 한다.
RX parser는 한 backend setup/read 완료를 기다리며 전체 decode를 중단하지 않는다. 이미 받은
bytes를 보관할 staging/원본 참조 budget이 없으면 connection-level backpressure도 필요하며,
ordered carrier와 bounded memory에서 모든 workload의 무조건적인 무정체를 보장하지 않는다.

decompressed header 크기, body bytes, transport/control queue와 malformed 응답/log의 자원 상한은
유지한다. pending RPC나 RPC별 정책 조회 수에 별도 quota를 적용하지 않으며 Host backend 채널
수의 상한은 유지한다. UID/정책/identity 문자열은 최초 HEADERS에서 검증하고 hot DATA에서는
held binding을 사용한다.

### 9.3 자원 증가식

n은 cluster node 수, N=n−1은 required remote node 수, W는 node당 ARM worker/RDMA owner 수,
K는 node pair당 전체 lane 수이며 기본 mode에서 K=W=16이다.
G는 node pair당 보안 group 수, I는 선택적 workload 조회 cache entry 수, R은 pending/in-flight/retiring RPC 수,
B는 local backend channel 수다. 동일 K/G 구성에서 한 DPU의 개략적인 자원은 다음과 같다.

| 자원 | 증가량 |
|---|---|
| D2D pinned mTLS control | N |
| local D2D RC QP/lane | N × K |
| D2D H2 connection | N × K. 각 lane에 하나 |
| ARM worker/RDMA DPA processing owner | 각각 W=16. peer 수와 무관하며 owner 하나가 N개의 peer QP 관리 |
| RDMA DPA SDK thread 객체 | 현재 owner 재사용 시 processing W + yield helper W = 2W. native DMA/mux/reverse는 별도 |
| 정상 TX+RX SA | N × 2G, rekey 중복·quarantine 별도 |
| carrier ring/scratch | N × K × lane당 예약 bytes |
| H2 connection 상태 | N × K × H2 설정·HPACK/window/queue 예약 |
| workload 조회 cache·RPC binding | I와 R에 비례, 별도 hard cap. pair별 context 등록 table 없음 |
| Host DMA/backend/H2 상태 | B와 local Host flow에 비례. Pod별 수요가 여기에 남음 |
| body/staging·in-flight 참조 | retained bytes와 outstanding 작업 수에 비례 |

B에는 worker별 목적지 channel과 보안 호환 조건별 분리가 포함된다. Pod 수 증가에 따라 D2D QP/H2는
고정할 수 있지만 모든 local DMA 자원이나 RPC metadata까지 상수가 되는 것은 아니다.
기본 단일 요청 방향에서는 **node당 QP endpoint와 D2D H2 수가 각각 16(n−1)**이다.
node pair당 논리 RC/H2 연결은 16개이고 양단의 물리 QP endpoint는 합계 32개다. full mesh의
논리 D2D H2 연결은 16×n(n−1)/2이며, endpoint 수를 connection 수로 중복 계산하지 않는다.
응답 때문에 추가 QP/H2를 만들지 않는다. 향후 양방향 요청 mode를 명시적으로 사용하면
K=2W=32가 되며 위 식에 방향 수를 다시 곱하지 않는다. QP별 ring/CQ와 shared owner 상태는
따로 계수하고 모든 QP가 반드시 전용 CQ 객체를 갖는다고 가정하지 않는다.

Global budget은 carrier, H2 queues/HPACK, workload cache/RPC, backend mapping, staging, pending setup,
retiring/quarantine을 모두 포함한다. manager가 owner별 제한된 예산 조각을 지급하고 local
counter로 소비하며 매 DATA마다 전역 atomic을 갱신하지 않는다. close/fence 미확정 예산은
다른 작업에 재발급하지 않는다.

## 10. 취소·종료·장애와 보안

### 10.1 RPC와 workload binding 종료

RPC 취소는 해당 H2 stream의 RST_STREAM과 local/backend 요청 취소로 전달한다. Wi가 late
DATA/완료를 기존 참조에 적용하고 관련 payload·DMA 참조가 사라진 뒤 RpcBinding을 회수한다.
H2 stream ID는 같은 connection에서 다시 사용하지 않으므로 별도 slot 재할당 절차를 만들지 않는다.
local DMA flow ID/token/mapping의 기존 close fence는 유지한다.

Pod 배치/삭제, local registration 또는 정책 철회를 관측하면 관련 신규 RPC를 차단하고
정책에 맞게 진행 중 요청도 취소/차단한다. 참조가 모두 끝난 binding만 제거한다. remote context
등록/철회 ACK나 context ID 재사용 절차는 없다. 비동기 topology/policy 조회와 backend setup의
늦은 완료가 취소된 stream이나 다른 H2 instance에 새 binding을 설치하지 않도록 검증한다.
원격 registration generation의 관측·철회 보장은 §5.5의 범위를 따른다.

H2 parser/HPACK 처리는 connection 일관성을 유지한다. 취소한 stream의 bytes를 임의로 건너뛰어
다음 frame 경계를 잃거나 다른 RPC의 response로 전달하지 않는다.

### 10.2 Lane/H2 종료와 복구

한 lane에 살아 있는 H2 connection은 항상 최대 하나다. GOAWAY, stream ID 고갈 또는 계획된
교체 시 그 lane의 신규 요청을 막고 진행 중 요청을 drain한다. 같은 Wi의 해당 peer 경로를
NotReady로 두며 기존 downstream의 신규 RPC를 다른 Wj의 lane으로 우회하지 않는다.
같은 lane에서 두 H2를 겹쳐 운영하지 않는다. downstream 재연결로 새 owner에 배치된 이후의
신규 RPC는 새 owner의 lane을 사용할 수 있지만 in-flight RPC의 migration은 아니다.

H2 종료 후 ARM parser/body reader, local DMA, NIC/DPA descriptor와 CQ 참조가 모두 끝나야 lane의
ring/MR를 반환할 수 있다. 최초 구현은 **lane/RC QP와 connection instance를 함께 재구성**해
이전 bytes와 새 H2 preface가 섞이지 않게 한다. 재구성은 manager가 수행하며 유효한 peer control과
무관 lane은 유지한다. 준비 완료 전에는 해당 lane이 NotReady다.

Connection-level protocol 오류, QP 장애는 그 lane의 여러 RPC에 영향을 준다. 실패를 명시적으로
상위에 전달하고 transport가 미확인 bytes를 다른 lane에 replay하지 않는다. 재시도 여부는 RPC의
method/idempotency, 전송 상태와 기존 L7 정책이 결정한다. 결과 불명 메모리는 quarantine한다.

Control authority 실효나 peer boot/key 교체는 해당 pool을 차단하고 재인증/새 instance로 복구한다.
TLS 전송과 RDMA post의 producer gate를 모두 닫고 callback/timer와 양쪽 transport 참조를 정리한다.
다른 pool의 정상 RPC는 유지한다.

NodePair의 요청 개시 방향 변경도 신규 RPC admission을 먼저 중단한 뒤 양쪽 lane과 관련
downstream/backend RPC를 drain/fence한다. 새 revision의 역할과 QP/H2를 준비하고 양단 READY를
확인한 뒤 새 방향의 배치·discovery를 활성화한다. 구·신 방향을 겹쳐 기본 K=16을 우회하지 않는다.

### 10.3 Node/group IPsec

전용 ALPN과 carrier/shared-H2 protocol version을 협상한다. 양쪽이 단일-H2-per-lane mode와
dmesh-src/dst의 UUID·port/Base64url 계약을 지원하지 않으면 명시적으로 거부하며 기존 mode로
자동 downgrade하지 않는다. 이 node-level 형식 협상은 Pod pair별 context 등록이 아니다.
D2D H2 bytes는 합의한 RDMA/IPsec 보호 안에서 운반하고 node control mTLS와 구분한다.

Key derivation에는 node/key/boot, control session, pool/group, key epoch, 방향/SPI를 포함한다.
Pod와 RPC별로 SA를 만들지 않는다. RX SA/local QPN 준비 → 양쪽 RX_READY → TX SA/remote QPN
규칙 → 양쪽 TX_READY → QP/보호 probe → ACTIVE barrier를 적용하고 평문/QPN miss는 DROP한다.
같은 key/salt를 여러 TX SA에 복제해 sequence-number 상태를 나누지 않는다.

현재 [crypto owner](../src/transport/peer/peer_crypto_owner.c)의 replay window, ESN 설정과 누적
SA ID 사용은 실장비 검증 대상이다. multi-lane loss/reorder에서 anti-replay drop을 측정하며
보호를 끄는 fallback은 하지 않는다. packet-count 상한 전에 rekey하고 실패하면 전송을 멈춘다.
rekey는 group의 새 post를 잠시 막고 필요한 NIC/crypto fence와 QPN 보호 전환을 완료한 뒤
재개한다. H2 byte 순서는 유지하고 pause/SA 중복분을 계측한다. 안전한 SA ID 재사용/owner
rollover도 별도 검증하며 pool의 장수명만으로 ID 고갈이 해결됐다고 가정하지 않는다.

## 11. 구현 단위와 검증 계획

### 11.1 코드 변경 책임

| 대상 | 변경 책임 |
|---|---|
| controller, topology/authority | Service/endpoint schema, 허용 call graph·모든 replica 후보의 NodePair 방향 검증, 방향 revision, snapshot index, 등록/배치·policy dependency |
| ARM sharded runtime·dispatcher placement | core pinning 검증, 기존 pair_restrict/load/steer와 connection scale-out·재연결 배치 재사용, Wi→peer Wi 고정 |
| peer node/manager/control/TLS | required peer 선행 준비, W=K와 i↔i·방향·header wire mode 확인, worker별 DPA owner로 모든 peer 관리, pool/lane lifecycle. pair context 등록 경로 제거 |
| carrier와 ARM/DPA bridge | header 없는 H2 bytes, ring delta·batch·fence, owner notification, 새 mode/version 검증 |
| DATA descriptor/shared ring·device pending 구조체 | DATA delta 제거, DPA의 tx_tail+bytes 계산, type별 union과 동일한 64B entry/정렬/stride, 양단 ABI/layout 정합성 (§6.1.2) |
| arena 설정·allocator와 WRITE payload/lease API | 64B header headroom 제거, source/length/capacity 정합성, ARM/DPA와 완료 회계의 실제 H2 byte 기준 통일 (§6.1.1) |
| Linkerd HTTP pool/connector | (Wi, peer node)의 유일한 H2 client, trusted origin과 선택 endpoint로 dmesh-src/dst 주입, endpoint replica 선택과 고정 lane lookup 분리 |
| receiving Linkerd/H2 adapter | dmesh-src/dst decode·UID 조회·request별 policy, destination 고정·내부 header 제거, H2D/D2H local backend demux와 Wi 고정 |
| dispatcher/comch/Host carrier | 기존 BACKEND_REQUEST/OPEN과 requested_worker 배치 재사용, Wi용 backend READY·close, incarnation 검증, 중복 setup과 cap |
| Rust DMA driver/backend registry | Wi-local channel publication/완료, 새 backend의 local H2 연결 |
| Host native core/Go integration | pending connection→Accept→Read, 기존 Conn 분리, late bytes와 mapping fence |
| build/layout/fake tests/fixture | protocol/descriptor 양단 정합성, cap, 실장비 receipt와 회귀 |

기존 [DPU dmesh adapter](../linkerd2-proxy/linkerd/app/src/dmesh.rs)의 connection identity와
[remote H2 pool](../linkerd2-proxy/linkerd/app/outbound/src/http/dmesh_remote_pool.rs)의 source/endpoint
분리 key를 그대로 적용하면 lane당 단일 H2 조건을 만족하지 못한다. request별 UID 기반
origin/endpoint adapter와 lane-owned H2 pool을 명시적으로 구현해야 한다.
[FusedHttpPolicy](../linkerd2-proxy/linkerd/app/inbound/src/policy/http.rs)의 connection-wide
client/TLS와 destination policy도 RPC별로 선택하도록 변경한다. 저수준 RDMA와 Host backend
기반을 재사용하되 기능이 이미 완성되었다고 해석하지 않는다.

재사용 범위는 worker별 runtime과 core affinity, descriptor 진행·완료의 owner 모델,
source downstream placement, destination의 requested_worker backend 생성이다. 새 구현 범위는
Pod pair admission을 NodePair pool로 바꾸는 manager/transport 계약, peer별 shared H2 pool,
RPC별 UID·인가·목적지 binding과 배치 방향 검증이다. 기존 slot budget이 worker당 peer별
QP 하나여도 현재 Pod pair에 묶인 slot을 여러 Pod가 공유하는 기능까지 구현된 것은 아니다.

제안 설정에는 required peer 집합, W(기준 16)와 K=W, ARM core/DPA EU map, NodePair별
request source/destination·검증 revision, 허용 호출 edge, 최대 peers/groups,
registered/staging bytes, Pod retained bytes, workload cache/RPC 수, pending 조회/backend 수와
connection별 HPACK encoder/decoder cap을 포함한다.
현재 `peer_config.h`의 cluster/worker/QP 상한은 구현 시 함께 재계산하고 ARM/device를 함께
빌드한다. worker 비대칭을 min 값으로 숨기지 않고 기본 계약 불일치로 처리한다.
향후 명시적인 양방향 요청 mode의 K=2W 수용량은 별도 검증한다. Host H2D DMA thread/flow
cap은 이 RDMA 상한과 별도다.

Startup receipt에는 mode/version, n/W/K/G, NodePair 방향·검증 revision, 양단 i↔i owner map,
실제 ARM core pinning·DPA EU, processing/helper/native DMA의 thread 수, lane당 H2 수, QP/CQ/ring/depth,
required/READY peer 수, mTLS/IPsec/RDMA bootstrap/H2 준비 시각, memory cap과 실패 원인을 남긴다.
UID decode·topology/정책 조회·backend setup·첫 RPC 지연도 따로 측정한다. context 등록 RTT는
없으며 key/nonce 전체는 로그에 남기지 않는다.

### 11.2 구현 단계

| 단계 | 범위 | 성공 조건 |
|---|---|---|
| A | fake carrier, K=1, dmesh-src/dst codec·여러 workload의 stream binding, 64B type/union descriptor와 protocol/version | 여러 Pod pair가 한 H2에서 정확히 구분, 추가 DATA header·DATA delta 없음, descriptor cacheline 격리, stream별 인가·취소 |
| B | 배포 prewarm, 실제 IMM+DPA, 1 worker, 64B headroom 제거, 목적지 backend 동적 생성 | 요청 없이 D2D H2 READY, 실제 H2 bytes만 WRITE/회계, 첫 RPC의 local backend→Accept/Read, DMA/NIC lifetime 보장 |
| C | VIP discovery/정책 bridge, registration 철회·새 Pod | replica/port 고정, UID 위조·오배송 없음, request별 identity/IP 인가, managed fallback 없음 |
| D | W=K=16, 여러 peer·Pod pair, 고정 affinity, DAG 배치 방향·failover 검증, 공정성·hard cap | Wi↔Wi별 QP/H2=1, processing owner는 node당 16, TX/RX worker handoff=0, 방향 위반 거절, resource slope 확인 |
| E | lane/control/Host 장애, GOAWAY·ID 고갈, rekey·장시간 | scope별 실패, 순서/instance 격리, bounded quarantine, 누적 SA ID 운영 |
| F | port schema 확장과 staging/copy 최적화 | 지원 범위별 독립 검증, ARM 비용·지연 A/B |
| 확장 | 기본 mode 검증 이후 별도 양방향 요청 mode W=16/K=32 | worker별 반대 역할 lane 사전 준비, 기본 mode로 자동 추가·downgrade 없음 |

시험용 policy stub은 운영 readiness의 근거가 아니다. mock 성공과 실제 QP/IPsec/DMA 동작을 구분한다.

### 11.3 필수 시험

| 시험 | 입력·주입 | 검증 |
|---|---|---|
| 배포 prewarm | Pod/RPC 0개, required peer 동시 기동, key/cap/SETTINGS 지연 | 모든 baseline H2까지 완료 전 READY 금지, startup 교착/요청 trigger 없음 |
| 단일 H2 | 여러 source/destination Pod pair, RPC concurrency 증가 | local QP와 D2D H2 수 모두 N×K, lane당 H2=1 |
| 고정 affinity | source connection이 W7 소유, peer W3에만 목적 backend 존재, W7 lane 포화·미준비 | A.W7→DPA7→peer DPA7→B.W7, B.W7용 backend 생성, W3 우회·TX/RX body handoff 없음 |
| 요청 방향 | 기본 W=K=16 단일 개시 방향과 역방향 응답, 반대 독립 RPC 주입 | 요청·응답은 같은 16 QP/H2, 반대 RPC 거절, reverse lane 자동 생성 없음 |
| DAG 배치 | A→B→C를 N1={A,C}/N2={B}에 배치, A/B replica 교차 배치 | Service DAG여도 방향 위반 검출, 현재 선택 외 failover·rolling 중간 후보까지 검증 |
| 역할·worker 변경 | NodePair 방향 변경·구신 replica 공존, 양단 worker 수 불일치 | 이전 역할 drain/fence와 새 READY 전 활성화 없음, min(worker) 축소·임의 remap 없음 |
| DPA owner 자원 | W=16에서 peer 수 증가, helper와 native mux/reverse 포함 | processing owner는 16 유지, QP는 16N, 현재 helper 포함 RDMA SDK thread는 32, 실제 EU·notification cap 검증 |
| UID header 위조·형식 | application의 내부 header, 누락·중복·comma 결합·잘못된 길이/Base64url/padding·비정규 encoding, port 0, unknown UID·다른 peer의 source·비로컬 destination | trusted 값으로 overwrite, strict decode·placement/local 등록 검사, header 제거, unauthorized Host delivery 0 |
| UID lookup·인가 | 같은 Pod pair의 동시 RPC, 서로 다른 namespace/ServiceAccount/IP, pending 중 topology/policy 변경·취소, source Service endpoint 미등록 | pair가 같아도 stream별 binding·인가, IP network 조건·identity별 rate limit 유지, source Service membership 불필요, 늦은 완료의 binding 재설치 없음, context 등록 RTT 없음 |
| HPACK indexing | src/dst 독립 재사용, 작은 table·eviction·literal·table size 변경·connection 재생성, 기존 authority와 Host 보존 | S+D×P 값 분리, cap 준수·miss 시 정상 복원, active binding 영향 없음, stale index·인가 cache 오용 없음, endpoint 고정과 요청 의미 유지 |
| H2 frame 분할 | header block/9B header/DATA 분할, ring wrap, 여러 RPC를 한 IMM batch에 배치 | parser 순서/HPACK 일관성, RPC 혼입 없음, WR/frame 경계 독립 |
| WRITE headroom 제거 | source가 region 시작인 경우, 앞쪽 guard pattern, 1/2/3B·최대 크기·연속 batch·ring wrap | 전송 bytes가 H2 입력과 정확히 일치, 64B 빈 prefix/길이 가산·누락 없음, source/descriptor/hold/counter 정합성, OOB·cap 계산 오류 없음 |
| DATA delta·64B descriptor | 비연속 source, 가변 길이, ring full/wrap, batch coalescing, credit 반환, stale binding | DPA 누적 bytes와 WRITE 목적지·완료 범위 정확, type별 union, sizeof/alignof/stride=64B·모든 entry의 cacheline 격리, ARM/device ABI와 publication 정합성 |
| Ring publication | plain WRITE 뒤 IMM, counter wrap, credit-only | tail delta로 정확한 byte 범위, received-bytes 합산 오해 없음 |
| RX owner | 여러 Pod pair 한 batch, 목적 backend가 X에만 있음 | Wi 소유 backend 생성, RPC별 다른 ARM 통지/dispatch 및 RX release gather 수 0 |
| Host backend 첫 요청 | READY/metadata 지연, 중복 요청, slot 부족 | BACKEND_REQUEST→BACKEND_OPEN→READY/publication→첫 bytes→Accept, bounded 실패 |
| Accept/Read | B0.Read 대기, 새 B1, B1 Accept/Read 지연 | B1은 새 Conn으로만 노출, B0 혼입 없음, pending budget 준수 |
| DMA lifetime | RX 원본 참조, 송신 CQE 지연, body 부분 소비, 취소/late completion | NIC/DMA/reader 완료 전 buffer 재사용 없음, 연속 prefix만 credit 반환 |
| 공정성 | bulk+작은 RPC, 느린 backend, UID/header flood | control 진행, buffer/credit backpressure, 다른 RPC 진행과 p99 측정; Pod별 RPC quota 보장 없음 |
| 연결 단위 부하 분산 | downstream H2 하나에 RPC 집중, 기존 scale-out·drain/재연결 | active RPC owner 고정, 새 downstream만 새 worker lane 사용, 병목·분산 효과와 자동 replay 부재 확인 |
| Service endpoint 교체 | 기존 X/N2→기존 Y/N3 | 신규 RPC만 Y, 기존 binding 변경 없음, N2/N3 TLS/QP/H2 유지 |
| Pod 재생성 | x1/N2 삭제, x2/N3 생성, 동일 IP와 갱신 지연 | old UID binding/backend 차단, 새 등록 확인, fence 전 old mapping 재사용 없음 |
| 같은 UID 재등록 | source/local destination Host 재등록, old DMA/reader 완료 지연 | source gate·local mapping fence 유지, 기존 binding의 새 mapping 자동 재연결 없음, remote generation 식별은 UID만으로 보장하지 않음 |
| Version/boot | Service 추가로 version 상승, version 불변 peer 재시작 | 전자는 물리/H2 유지, 후자는 해당 pool 새 instance 준비 |
| RPC 취소 | body 미소비, backend/DMA 진행 중 RST | 해당 RPC만 실패, 다른 RPC와 H2 유지, late 참조 안전 |
| H2 교체 | GOAWAY·stream ID 고갈, 긴 RPC, 종료 지연 | 해당 Wi lane 신규 요청 차단, 다른 worker 우회 없음, drain/재구성, 동일 lane H2 중첩·old bytes 혼입 없음 |
| 장애·보안 | QP/Host/control 상실, 잘못된 QPN/평문, replay/rekey | 영향 scope만 차단, DROP/fence 확인, 자동 replay 없음 |
| Cap·장시간 | N/K/I/R/B 증가, 반복 생성/철회와 cleanup 실패 | retiring/quarantine 포함 hard cap, SA ID·queue·memory 고갈 명시적 처리 |

### 11.4 성능 검증

- N/K를 고정하고 Pod pair와 RPC concurrency를 늘려 D2D QP/H2 수가 일정한지 확인한다.
  workload cache/RPC/local backend와 connection별 HPACK의 별도 증가량, RSS/registered bytes와 실제 cap을 함께 보고한다.
- ARM worker cycles/instructions per RPC, utilization, HPACK·UID encode/decode·topology/policy·body 처리 비용,
  RX copy bytes, DMA/WR completion 수와 batching을 분해한다. 정상 TX/RX의 cross-worker request/body
  handoff와 RX release gather가 0인지 계측하고 setup/control mailbox와 구분한다.
- DPA CQ backlog, producer queue delay, fence occupancy, ring retained bytes, H2 windows,
  pending 조회/backend, control 최대 service gap, Pod별 p99를 수집한다.
- 배포/복구 시간, warm 첫 RPC, workload 조회 cache miss, local backend cold miss를 구분한다.
  정상 첫 요청 구간의 D2D TLS/QP/bootstrap/H2 handshake 증가 수와 context 등록 RTT는 0이어야 한다.
  src/dst 독립 indexing의 hit율·literal bytes·table churn을 표와 함께 보고한다.
- W=K=1→16으로 늘릴 때 worker별 peer lane/H2 비용과 connection 배치 병렬성 개선을 비교한다.
  downstream H2 하나에 집중된 부하와 여러 connection으로 scale-out한 부하를 나누어 측정한다.
  하나의 H2에는 HPACK/window/parser/encoder의 직렬 실행 지점이 남으므로 RPS 증가를 가정하지 않는다.
- node 수를 늘릴 때 QP/H2는 16(n−1), RDMA processing owner는 16으로 유지되는지 확인한다.
  현재 yield helper와 native DMA/mux/reverse를 포함한 SDK thread·EU·notification 사용량을 따로 보고한다.
- Copy를 추가해 ring 회수를 앞당기는 효과와 ARM 병목 악화를 A/B하고, 필요한 registered
  staging만 사용한다. 다른 worker의 미등록 arena pointer를 QP/DPA에 직접 넘기지 않는다.

검증 완료의 기준은 **Wi↔Wi별 QP/H2 하나와 node pair의 단일 요청 개시 방향,
RPC별 dmesh-src/dst 복원과 올바른 caller 권한·목적지, TX/RX worker affinity와 안전한 Host
연결·buffer 수명, node 수와 설정에 따른 bounded 자원**이다.
