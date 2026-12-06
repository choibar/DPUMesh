# scripts: 데이터를 만든 스크립트

측정에 쓴 그대로의 사본이다. 원본은 `~/microservices-demo/mesh-bench/nodpa-20261206`(chain과 DPU 쪽)과 `mesh-bench/overhead`(하네스)에 있다. 코드는 DPUMesh branch `test/arm-dma-pr`(`~/DPUMesh-armdma`)다. sleep/wake는 그 branch의 c525022다(같은 commit이 `exp/arm-dma`에 18d3de0으로 있다).

| 파일 | 하는 일 |
|---|---|
| `nodpa.py` | 결과 폴더에서 `../raw`의 CSV를 만들고 `../fig`의 그림을 그린다. 폴더는 `mesh-bench/results/` 기준이고 matplotlib이 필요하다. 그림만 다시 그릴 때는 `python3 nodpa.py - ../raw ../fig`다. 측정 그대로의 명령은 아래와 같다 |
| `chain/chain-nodpa.sh` | 순서: jet2 CPU 고정과 확인, DPU `set_emu_param` 정지, control plane 연결, `RUNS`의 run마다 DPU proxy 환경(`nodpa_env`: M Mbp A0 A As B M2 A02 A2)을 정하고 하네스 실행, 끝나면 복구. `measurement/microbench`의 Optimized transport 행을 만든 `mesh-bench/aligned-20261123/chain-rpc1-aligned.sh`의 사본이고, 바뀐 것은 tree, binary 이름, `nodpa_env`다 |
| `chain/a02-main.sh` | Arm transfers, always polling의 worker 2개(A02) 측정: sweep 두 번. 시작 전에 DPU에 다른 사람의 login과 process가 없는지 확인한다 |
| `chain/a0-main.sh` | Arm transfers, always polling(A0) 측정: sweep 두 번, 이어서 instruction 측정. 각 단계 전에 DPU에 다른 사람의 login과 process가 없는지 확인한다 |
| `chain/sleep-main.sh` | Arm transfers(As, sleep/wake 장치를 켠 Arm 구성) 측정: As, M 확인, As 순서의 sweep, 이어서 As와 M의 instruction 측정. 각 단계 전에 DPU에 다른 사람의 login과 process가 없는지 확인한다 |
| `chain/after-main.sh` | 본 chain 뒤에 M2 2회차 재측정과 instruction 측정(`DPU_INST=1`, 고정 부하 여섯 점)을 이어서 돌렸다. 각 단계 전에 DPU에 다른 사람의 login과 process가 없는지 확인한다 |
| `chain/capenv.sh` | chain이 읽는 환경: HTTP/2 reset 한도 등 |
| `overhead/run_rpc1_nodpa.py` | `run_rpc1_ns.py`에 B의 pod 환경(`RPC1_POD_ENV`)과 instruction 측정(`DPU_INST=1`)을 더한 것 |
| `overhead/run_rpc1_ns.py` | D3-l7을 namespace strawman에서 돌리는 하네스(aligned 측정과 같다) |
| `overhead/run_rpc1.py`, `run_cap.py` | 하네스: DPU proxy 시작(CPU 1 고정, 인터럽트 배치), Go gRPC 앱 배포, 요청률 sweep(점마다 새 client process), host와 DPU CPU 기록, 멈춤 규칙, 정리 |
| `dpu-scripts/` | DPU 쪽: `start.sh`, `env.sh`(binary `linkerd2-proxy.nodpa`), `irq.sh`, `nsrelay.py`, jet2 쪽 `host-net.sh`. `build.sh`(DPU에서 transport와 proxy 빌드), `push.sh`(jet2 tree를 DPU로) |
| `cluster/rebuild.sh`, `kube-flannel.applied.yml` | 12-06에 클러스터를 기존 파일로 다시 만든 순서와 그때 적용한 flannel manifest |

측정 그대로의 `nodpa.py` 명령:

```
python3 nodpa.py "nodpa-20261206-noc6:m-1=M+mbp-1=Mbp+a-1=A+b-1=B+m2-1=M2+a2-1=A2+a2-2=A2+m2-2=M2~+b-2=B+a-2=A+mbp-2=Mbp+m-2=M+m2-2b=M2,nodpa-inst-20261206-noc6:m-i=M+b-i=B+a-i=A+mbp-i=Mbp,nodpa-sleep-20261206-noc6:as-1=As+m-c=M+as-2=As,nodpa-sleep-inst-20261206-noc6:as-i=As+m-ci=M,nodpa-a0-20261206-noc6:a0-1=A0+a0-2=A0,nodpa-a0-inst-20261206-noc6:a0-i=A0,nodpa-a02-20261206-noc6:a02-1=A02+a02-2=A02" ../raw ../fig
```

chain의 helper 경로(`$S/helpers`, 비밀번호 파일)는 측정 세션의 폴더를 가리킨다. 다시 돌릴 때는 그 경로를 바꾼다.
