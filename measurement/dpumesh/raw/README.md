# raw: DPUMesh의 측정값

`../scripts/export.py`가 `~/microservices-demo/mesh-bench/results`의 원본 폴더에서 만든다. 값은 고치지 않고 옮기기만 한다. 열의 정의는 `measurement/ob/raw/README.md`와 `measurement/dsb-patch/raw/README.md`의 "공통 정의"와 같다.

## 파일

| 파일 | 한 줄 | 원본 | 쓰는 곳 |
|---|---|---|---|
| `load_curve_ob.csv` | OB 부하 하나 | `dpumesh-allpr-curve-20261118-noc6/points.csv` | `paper/6.1/figure/make_e2e.py` (곡선, 최대 처리량) |
| `load_curve_dsb.csv` | DSB 부하 하나 | `dsb-dpu-20261118-noc6/D2-l7/rep1/r*/{summary,snap}.json`, `wrk2-*.txt` | 〃 |
| `rpcsize.csv` | 구성 × 단계 × 메시지 크기 | `rpcsize-allpr-20261118-noc6/{N0,S2,G1-allpr}/results.json` | `paper/6.2/figure/make_micro.py` (`latency` 단계만) |

## `load_curve_{ob,dsb}.csv`의 열

`measurement/{ob,dsb-patch}/raw/load_curve.csv`와 같은 열에 DPU 열 두 개를 더했다.

| 열 | 뜻 |
|---|---|
| `mesh`, `config`, `policies` | `DPUMesh`, `D2-l7`, `base`(L7 경로만) |
| `rate_rps` | 보낸 부하(req/s) |
| `host_cores` | jet2의 `/proc/stat` busy core에서 로그인 세션(`user.slice`)을 뺀 값 |
| `p50_ms`, `p99_ms` | 지연 |
| `completed_rps` | 완료된 요청의 처리량. DSB는 baseline과 같은 함수(`wrk2_rps`, wrk2가 기록한 구간)로 계산했다 |
| `achieved_rps` | 성공 처리량 = `completed_rps × (1 − fail_rate)` |
| `dropped`, `fail_rate` | 못 보낸 요청 수, 실패한 요청의 비율 |
| `status` | `clean`, `low_rps`, `dropped`, `some_failed`, `failed`. 뜻은 baseline과 같다 |
| `dpu_cores` | DPU의 `/proc/stat` busy core(16개 전부) |
| `dpu_proxy_cores` | DPU proxy 프로세스의 core |

## `rpcsize.csv`의 열

| 열 | 뜻 |
|---|---|
| `config`, `cfg` | 이름(`No sidecar`, `DPU proxy over TCP`, `DPUMesh`)과 원본 키(`N0`, `S2`, `G1-allpr`) |
| `phase` | `latency`(연결 1, 동시 호출 1), `rate`(연결 4, 정해진 요청률, open loop), `max`(연결 4 × 동시 16, closed loop) |
| `size_bytes`, `conns`, `inflight`, `offered_rps` | 메시지 크기, 연결 수, 동시 호출 수, 보낸 요청률(`rate`만) |
| `rps`, `calls`, `errors` | 처리한 호출의 초당 수, 호출 수, 실패 수 |
| `p50_us`, `p90_us`, `p99_us` | 호출 하나의 지연 |
| `host_busy_cores` | jet2 `/proc/stat` busy(로그인 세션을 빼지 않았다) |
| `app_cores` | client pod와 server pod의 cgroup CPU |
| `dpu_busy_cores` | DPU `/proc/stat` busy (TCP 구성은 없다) |
| `gbps_each_way` | 한 방향의 처리량 |
