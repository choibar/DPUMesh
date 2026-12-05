# scripts

| 파일 | 하는 일 |
|---|---|
| `pcost_split_2n.py` | 결과 폴더의 점마다 서버별 분해와 두 서버 합 → `../raw/split_*.csv` |
| `pcost_split.py`, `gosym.py` | 서버 하나의 분해(`measurement/policy-split`과 같은 파일), Go `.gopclntab`에서 함수 이름 |
| `classify.py`, `hostdp.py` | proxy 이름 규칙과 kernel/user 구분, management 계산(`mesh-bench/overhead/`의 사본, 측정 때와 같은 파일) |
| `plot_pcost.py` | 그림과 그림 데이터(`../raw/fig_*.csv`). `SERVER=both`(기본) 또는 `jet1`, `jet2`. drop·실패·재시작이 있거나 p99 200 ms 이상인 점은 뺀다 |
| `harness/master-2n.sh` | 측정 실행: OB, DSB 순서로 `run_2n.sh`(사본)를 계획 `pcost-2n.sh`와 함께 실행 |
| `harness/pcost-2n.sh` | 구성과 부하, ambient waypoint 설정 |
| `harness/run_2n.sh`, `run_2n.py` | 두 노드 harness(`microservices-demo/mesh-bench/overhead/`의 사본). `PERF2N=1`: 점마다 두 서버 perf, `LG_TW=keep`: 부하 생성기의 `tcp_tw_reuse`를 건드리지 않음. `run_2n.sh`의 `check` 단계가 읽는 노드 하나 측정의 파일 이름만 측정 때와 다르다(그때 이름 `fig_load.csv`, 지금 `load_curve.csv`) |

```
R=microservices-demo/mesh-bench/results/twonode-pcost-20261123-noc6
python3 pcost_split_2n.py $R/ob ob ../raw/split_ob.csv
GOSYM_BIN=<hotel-reservation 이미지의 /go/bin 사본> python3 pcost_split_2n.py $R/dsb dsb ../raw/split_dsb.csv
python3 plot_pcost.py ../raw/split_ob.csv ../fig/fig_policy_split_ob ob 500,1000,2000     # matplotlib
python3 plot_pcost.py ../raw/split_dsb.csv ../fig/fig_policy_split_dsb dsb 500,1000,2000
```

- 비밀번호(jet1·rapids4의 sudo)는 실행 중에만 `helpers/.pw`에 있고 끝나면 지운다. 사본에는 넣지 않았다.
- `pcost_split_2n.py`는 점 폴더 안에 `split-<server>/`(서버 하나의 meta.json과 파일 링크, `buckets.json` 캐시)를 만든다. 원본 perf와 summary는 바꾸지 않는다.
