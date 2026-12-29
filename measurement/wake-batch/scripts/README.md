# scripts: 데이터를 만든 스크립트

`wake.py`는 raw와 그림을 만드는 script다. 그 밖의 파일은 측정에 쓴 그대로의 사본이다. 원본은 `~/microservices-demo/mesh-bench/wake-20261207`(chain, runner, DPU 쪽)과 `mesh-bench/overhead`(gRPC 하네스)에 있다. 코드는 DPUMesh branch `test/wake-pr`(`~/DPUMesh-wake`)의 629f9be(proxy `DMESH_WAKE_EACH=pass`), 9a0f34f(proxy `DMESH_LOOP_STATS`)다. 그 아래 9b9af2b에는 이 폴더에 없는 두 구성의 스위치(host `DPUMESH_WAKE_EACH`, proxy `DMESH_WAKE_EACH=1`)가 있다. 세 commit은 로컬에만 있다.

| 파일 | 하는 일 |
|---|---|
| `wake.py` | 결과 폴더에서 `../raw`의 CSV를 만들고 `../fig`의 그림을 그린다(matplotlib 필요). 그림만 다시 그릴 때는 `python3 wake.py ../raw ../fig`다 |
| `chain/chain-nodpa.sh` | gRPC microbench 한 run. measurement/no-dpa와 dpa-read의 chain에 이 측정의 구성을 더했다. 우리 namespace(`MB_NS=jukebox-rpc`, `CP_NS=jukebox-cp`)를 쓰고, 모든 pod에 `DPUMESH_WAIT_STATS`를 준다 |
| `chain/wake-main.sh` | smoke, sweep 여섯 번, instruction 측정 세 번을 차례로 돌린다(DPUMesh sweep 두 번이 여기서 나왔다). 각 run 전에 다른 사람이 HW를 쓰는지 확인하고 기다린다 |
| `chain/wake-next.sh` | wake-main.sh가 끝나면 새 tree를 DPU에 올려 빌드하고, one completion per pass의 sweep 한 번과 instruction 측정을 돌린다 |
| `chain/wake-prof.sh` | profile 측정: worker loop의 counter를 켜고(`DMESH_LOOP_STATS=1`) `DPU_PERF=1`로 세 구성을 한 번씩 돌린다 |
| `chain/wake-stage.sh` | 단계 profile: counter를 켜고 `DPU_PROF2=1`로 DPUMesh와 one completion per pass를 한 번씩 돌린다 |
| `chain/push.sh`, `chain/build.sh` | jet2 tree를 DPU의 `~/DPUMesh-nodpa`로 올리고, transport·DPA kernel·proxy·`dpumesh_dpu`를 빌드한다. 바꾸는 binary는 md5 이름으로 남긴다 |
| `chain/cp-setup.sh` | DPU proxy를 클러스터의 Linkerd control plane에 잇는다(ServiceAccount와 인증서, ssh 전달). 12-07에 namespace를 환경 변수로 바꿀 수 있게 하고(`CP_NS`), collector가 없을 때는 그 포트를 전달하지도 확인하지도 않게 고쳤다 |
| `dpu-scripts/` | DPU의 proxy 실행(start.sh, env.sh, nsrelay.py), 인터럽트 고정(irq.sh) |
| `overhead/` | gRPC 하네스(`run_rpc1.py`, `run_cap.py`, `run_rpc1_ns.py`)와 pod 환경 wrapper(`run_rpc1_nodpa.py`; `DPU_INST=1`은 instruction 측정, `DPU_PROF2=1`은 단계 profile을 점마다 더한다). 하네스의 `run.py`는 pod namespace를 `MB_NS`로 바꿀 수 있게 한 줄만 고쳤고(기본값은 예전 그대로 `boutique`), `run_cap.py`의 workload identity가 그 namespace를 따른다 |

**사본을 읽을 때 알아 둘 것:** chain 파일들은 이 폴더에 없는 구성(Host: one event per wake, DPU worker: one completion per wake)과 instruction 측정도 같이 돌렸다(REPORT 7절).

raw와 그림을 만든 명령(폴더는 `mesh-bench/results/` 기준; W, WP는 `../raw/README.md`의 구성 키):

```
python3 wake.py ../raw ../fig grpc=wake-20261207-noc6:w-1=W+w-2=W+wp-1=WP prof=wake-prof-20261207:lw-p=W+lp-p=WP stage=wake-stage-20261207:ls-w=W+ls-p=WP
```
