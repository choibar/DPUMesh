# scripts

| 파일 | 하는 일 |
|---|---|
| `export.py` | 원본 폴더(`~/microservices-demo/mesh-bench/results`)에서 `../raw`의 CSV 세 개를 만든다 |
| `chain-allpr.sh` | OB 부하 곡선을 잰 chain (`dpumesh-allpr-curve-20261118-noc6`에 있던 사본) |
| `chain-dsb-dpu.sh`, `run_dsb_dpu.py`, `build_dpumesh.sh` | DSB 부하 곡선의 chain, runner, DPUMesh용 서비스 build (`dsb-dpu-20261118-noc6`에 있던 사본) |
| `chain-rpcsize.sh` | rpc-size chain (`rpcsize-allpr-20261118-noc6`에 있던 사본) |
| `run_rpcsize.py` | rpc-size runner. 2026-11-27에 `mesh-bench/overhead/`에서 복사했다. 측정 당시(11-18) 이후에 바뀌었을 수 있다 |

그림은 `paper/6.1/figure/make_e2e.py`, `paper/6.2/figure/make_micro.py`가 `../raw`에서 그린다.
