# scripts: 두 노드 OB 측정에 쓴 스크립트

`../raw`의 데이터와 `../fig`의 그림을 다시 만드는 데 필요한 스크립트의 사본이다. 폴더 이름은 원래 위치와 같다. 스크립트가 서로를 `../overhead/`, `../k8sob/` 같은 상대 경로로 부르기 때문이다.

| 폴더 | 원래 위치 | 내용 |
|---|---|---|
| `overhead/` | `microservices-demo/mesh-bench/overhead/` | 두 노드 측정(`run_2n.sh`, `run_2n.py`, `nodesnap.py`, `mk2n.py`, 노드·mesh·부하 생성기 설정), 노드 하나 측정과 같은 부분(`run.py`, `run_mi.py`, `mk.py`, k6 스크립트, mesh 값 파일), 분석·export |
| `overhead/run_2n-plans/` | 같은 곳 | 단계 계획: 사전 측정, 배치 후보, 본 측정, ambient 정책 모두 다시 재기 |
| `k8sob/` | `microservices-demo/mesh-bench/k8sob/` | OB 매니페스트 생성(`gen.py`, `mk.py`가 부른다) |
| `launch/` | 측정 세션의 작업 폴더 | 단계를 차례로 시작한 스크립트와 ssh·sudo helper |

그림 그리기는 `measurement/plot_figs_2n.py`다. 그림을 그리면서 그림마다 그린 값을 `../raw/fig_<그림>.csv`로 쓴다.

## 측정

결과 폴더는 `microservices-demo/mesh-bench/results/twonode-ob-20261113-noc6/`다.

| 순서 | 계획 | 결과 | 내용 |
|---|---|---|---|
| 1 | `run_2n.sh` 단계 `check` | `check/one` | 노드 하나 배치, no sidecar 500 req/s: rapids4에서 보낸 부하가 노드 하나 측정과 맞는지 |
| 2 | `ob-pilot-split.sh` | `pilot/split` | 26 pod로 L7 경로만 곡선 1,000 req/s 간격, ambient waypoint의 크기·위치 비교 |
| 3 | `ob-layout.sh` (`NAME`, `PODS`, `WPLS`) | `layout/k1`–`k4`, `s1`, `s2` | 배치 후보마다 no sidecar와 mesh마다 L7 경로만 곡선 |
| 4 | `ob-main.sh` | `part1`, `load`, `knee/r1`, `knee/r2` | 본 측정: 요청 하나씩과 100–1,000 req/s, 부하 곡선, 무릎 반복 두 번(`knee2n_plan.py`가 계획을 만든다) |
| 5 | `ob-redo-amball.sh` | `load/amb-hi`, `knee/r*/amb-hi` | ambient 정책 모두의 곡선과 무릎 반복. 4단계에서 waypoint를 기다리다 배포가 실패해 다시 쟀다 |
| 6 | `ob-amb6x4.sh`, `ob-amb6x4-redo.sh` | `load/amb-6x4`, `knee/r*/amb-6x4` | ambient 두 곡선을 waypoint 6 × 4로 3,500 req/s부터 세 번. `ob-amb6x4-redo.sh`는 rapids4의 확인 요청이 한 번 실패해 건너뛴 L7 경로만 한 번 |

- `launch/start2n-ob.sh`가 `run_2n.sh`의 사본을 떠서 환경변수와 함께 실행한다. 다른 `launch/` 스크립트는 앞 단계가 끝나기를 기다렸다 다음 단계를 시작한다.
- 결과 폴더의 `config/`에 각 실행의 `run_2n.sh`, 계획 파일, 값 파일 사본이 있고, `chain.log`에 단계마다 세 기계의 설정이 남아 있다.

## 측정값에서 그림까지

```
python3 overhead/export_2n.py ob <results>/twonode-ob-20261113-noc6 ../raw   # raw의 측정값과 그림의 입력
python3 ../../../plot_figs_2n.py ../raw ../fig                                  # 그림, raw/fig_<그림>.csv(그린 값)
python3 overhead/tables_2n.py <results>/twonode-ob-20261113-noc6 ../raw      # REPORT의 표
python3 overhead/cap2n.py <results>/twonode-ob-20261113-noc6/layout/k1       # 배치 후보의 막힘 표
```

## 주의

- **경로:** 스크립트 안의 경로는 원래 위치를 가리킨다. 다시 돌리려면 `launch/*.sh`의 `S`, `OV`, `R`와 `run_2n.sh`의 경로를 바꿔야 한다.
- **측정 때와 다른 곳:** `overhead/run_2n.sh`의 `check` 단계는 노드 하나 측정의 `raw/load_curve.csv`를 읽는다. 측정 때 돈 사본(결과 폴더의 `config/`)은 같은 파일을 그때 이름인 `fig_load.csv`로 읽었다. 나머지 harness 사본은 측정 때와 같다.
- **비밀번호:** jet1과 rapids4의 root 작업은 sudo 비밀번호 파일(`helpers/.pw`, 실행 중에만 있고 끝나면 지운다)로 한다. 사본의 `launch/`는 그 비밀번호를 환경변수 `SUDO_PW`로 받는다. 비밀번호는 넣지 않았다.
- **넣지 않은 것:** OB 소스와 빌드(노드 하나 측정과 같다), Cilium chart(`cilium-1.20.4.tgz`, 공식 배포본), rapids4의 wrk2 빌드(DSB용).
