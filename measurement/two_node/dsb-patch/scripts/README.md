# scripts: 두 노드 DSB(hotelReservation, choibar fork) 측정에 쓴 스크립트

`../raw`의 데이터와 `../fig`의 그림을 다시 만드는 데 필요한 스크립트의 사본이다. 폴더 이름은 원래 위치와 같다. 스크립트가 서로를 `../overhead/`, `../dsb-choibar/` 같은 상대 경로로 부르기 때문이다.

| 폴더 | 원래 위치 | 내용 |
|---|---|---|
| `overhead/` | `microservices-demo/mesh-bench/overhead/` | 두 노드 측정(`run_2n.sh`, `run_2n.py`, `nodesnap.py`, `mk2n.py`, 노드·mesh·부하 생성기 설정), 노드 하나 측정과 같은 부분(`run.py`, `run_mi.py`, `mk.py`, mesh 값 파일), 분석·export(`export_2n.py`, `tables_2n.py`, `cap2n.py`, `layout2n.py`, `knee2n_plan.py`, `wrk2rps.py`) |
| `overhead/run_2n-plans/` | 같은 곳 | 단계 계획(`dsbp-*.sh`) |
| `dsb-choibar/` | `microservices-demo/mesh-bench/dsb-choibar/` | hotelReservation 배포(`mk.py`: helm chart 렌더링, 배치 `HR_LAYOUT`, frontend의 노드 `HR_NODES`), `run_dsb.py`, 패치·빌드(`patch_hotel.py`, `build.sh`), cilium-envoy 값 파일(16 worker `cilium-envoy-req4.yaml`, 32 worker `cilium-envoy-req4-c32.yaml`) |
| `launch/` | 측정 세션의 작업 폴더 | `start2n-dsbp.sh`(`run_2n.sh`의 사본을 떠서 환경변수와 함께 실행)와 ssh·sudo helper |

그림 그리기는 `measurement/plot_figs_2n.py`다. 그림을 그리면서 그림마다 그린 값을 `../raw/fig_<그림>.csv`로 쓴다.

## 측정

결과 폴더는 `microservices-demo/mesh-bench/results/` 아래다. 각 줄은 `launch/start2n-dsbp.sh`에 `plan=` 하나와 환경변수를 주어 실행했다(`RES_DIR`이 결과 폴더).

| 순서 | 계획 (환경변수) | 결과 | 내용 |
|---|---|---|---|
| 1 | `run_2n.sh` 단계 `check` | `twonode-dsbp-20261114-noc6/check/one` | 노드 하나 배치, no sidecar 500 req/s |
| 2 | `dsbp-layout.sh` (`NAME`, `HR`), `dsbp-layout-n0.sh` | `…1114…/layout/d1`–`d7` | 배치 후보마다 no sidecar와 mesh마다 L7 경로만 곡선(1,000 req/s 간격). `CIL2=1`이면 Cilium을 한 번 더(`cil2`) |
| 3 | `dsbp-ciltest.sh` (`NAME=c5`, `HR`) | `…1114…/layout/c5` | cilium-envoy 32 worker: L7 경로만 세 배포, 정책 모두 한 배포 |
| 4 | `dsbp-main.sh` | `twonode-dsbp-20261115-noc6/pilot`, `part1`, `load`, `knee/r1`, `knee/r2` | 본 측정: 0단계(1-replica waypoint의 위치), 요청 하나씩과 100–1,000 req/s, 부하 곡선, 무릎 반복 두 번(`knee2n_plan.py`가 계획을 만든다) |
| 5 | `dsbp-lext.sh` | `…1115…/load-ext/r1`–`r3` | Linkerd L7 경로만 곡선을 새 배포 세 번으로 무릎까지 |
| 6 | `dsbp-aext.sh` | `…1115…/load-ext/r*/amb-12x4` | ambient 두 곡선의 waypoint 12 × 4를 9,000–11,500 req/s에서 세 번 |

본 측정(4)의 환경변수:

```
RES_DIR=…/twonode-dsbp-20261115-noc6 L=split PODS="HR_LAYOUT=frontend=10,search=4,profile=3,reservation=2,rate=2" \
TOP=24000 N0_TOP=44000 STEP=500 WP_LO=4x4 WP_LO_TOP=6000 WP_ABOVE=8x4 WP_TOP=12x4 WP_TOP_FROM=12000 \
KNEE_PAST=2000 KNEE_WARM_LINKERD=500 bash launch/start2n-dsbp.sh plan=overhead/run_2n-plans/dsbp-main.sh
```

5, 6은 `RES_DIR`, `L`, `PODS`만 같게 준다.

- 결과 폴더의 `config/`에 각 실행의 `run_2n.sh`, 계획 파일, 값 파일 사본이 있고, `chain.log`에 단계마다 세 기계의 설정이 남아 있다.
- `dsbp-main.sh`의 `CIL_MAIN`(Cilium 값 파일 바꾸기)은 이 측정에서 쓰지 않았다(16 worker 기본값, 보고서 2.3).

## 측정값에서 그림까지

```
WP_LADDER=4x4,8x4,12x4 FIGD_XMAX=2.0 \
  python3 overhead/export_2n.py dsbp <results>/twonode-dsbp-20261115-noc6 ../raw   # raw의 측정값과 그림의 입력
python3 ../../../plot_figs_2n.py ../raw ../fig                                     # 그림 (matplotlib), raw/fig_<그림>.csv(그린 값)
python3 overhead/tables_2n.py <results>/twonode-dsbp-20261115-noc6 ../raw         # REPORT의 표 (4.3, 4.4)
python3 overhead/cap2n.py <results>/twonode-dsbp-20261114-noc6/layout/d1          # 배치 후보의 막힘 표
```

## 주의

- **경로:** 스크립트 안의 경로는 원래 위치를 가리킨다. 다시 돌리려면 `launch/start2n-dsbp.sh`의 `S`, `OV`와 `run_2n.sh`의 경로를 바꿔야 한다.
- **측정 때와 다른 곳:** `overhead/run_2n.sh`의 `check` 단계는 노드 하나 측정의 `raw/load_curve.csv`를 읽는다. 측정 때 돈 사본(결과 폴더의 `config/`)은 같은 파일을 그때 이름인 `fig_load.csv`로 읽었다. 나머지 harness 사본은 측정 때와 같다.
- **비밀번호:** jet1과 rapids4의 root 작업은 sudo 비밀번호 파일(`helpers/.pw`, 실행 중에만 있고 끝나면 지운다)로 한다. 비밀번호는 넣지 않았다.
- **넣지 않은 것:** hotelReservation 소스와 이미지(노드 하나 측정과 같다, `measurement/dsb-patch/scripts`), Cilium chart(`cilium-1.20.4.tgz`, 공식 배포본), rapids4의 wrk2 빌드(jet1의 `~/wrk2-src/wrk2`와 같은 소스).
