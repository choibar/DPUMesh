# scripts: OB 측정에 쓴 스크립트

`../raw`의 데이터와 `../fig`의 그림을 다시 만드는 데 필요한 스크립트다(40개). 폴더 이름은 원래 위치와 같다. 스크립트가 서로를 `../overhead/`, `../k8sob/` 같은 상대 경로로 부르기 때문이다.

| 폴더 | 원래 위치 | 내용 |
|---|---|---|
| `chain/` | 측정 세션의 작업 폴더 | 단계 실행 스크립트. 노드 설정, 단계 순서, 결과 폴더를 정한다 |
| `chain/helpers/` | 같은 곳 | `sudo2`(jet2 root), `j1`(jet1 ssh), `askpass` |
| `overhead/` | `microservices-demo/mesh-bench/overhead/` | 배포와 측정(`run_baselines.sh`, `run_mi.py`, `run.py`, `mk.py`, mesh 설치, k6 스크립트), 그림 데이터 계산 |
| `k8sob/` | `microservices-demo/mesh-bench/k8sob/` | OB 매니페스트 생성(`gen.py`, `mk.py`가 부른다) |
| `ana/` | `mesh-bench/results/` 아래 각 `ana/` | 점 표, 정책 비용, perf 분해 |

그림 그리기는 `measurement/plot_figs.py`(맨 위)다.

## 측정

결과 폴더는 `microservices-demo/mesh-bench/results/` 아래다.

| 순서 | 스크립트 | 결과 | 내용 |
|---|---|---|---|
| 1 | `chain/chain-p26.sh` (part 1) | `p26-20261111-noc6` | 모든 구성의 250, 500, 1,000 req/s와 요청 하나씩 |
| 2 | `chain/chain-p26b.sh` | `p26-20261111-noc6/load`, `/perf`, `-lowload-noperf`, `-lowload-perf` | 부하 곡선(250 req/s 간격), 500 req/s perf, 100·250 req/s |
| 3 | `chain/chain-p26r.sh` + `redo-parts.txt` | `p26-20261111-noc6-redo` | 로그인 세션이 CPU 구간에 0.3 core 이상 겹친 점을 다시 잼 |
| 4 | `chain/chain-p26k.sh` (2회) | `p26-20261111-noc6-knee/r1`, `r2` | 부하 곡선의 무릎을 두 번 더 잼 |

- `merge_parts.py`: 부하 구간마다 다른 waypoint 설정으로 잰 Istio ambient를 한 구성으로 묶는다.
- 단계 실행 스크립트가 기록용으로만 부르는 `knobs.sh`(노드 설정을 `chain.log`에 남김)와 `cpuidle_log.py`(C-state 체류 기록)는 넣지 않았다. 없어도 측정은 그대로 진행된다.

## 측정값에서 그림까지

```
python3 ana/export_points.py <results>/p26-20261111-noc6/ana p26    # 점 표 (host CPU 등)
python3 overhead/export_raw.py p26 ../raw                          # raw/points.csv, raw/cpu.csv
python3 overhead/export_figdata.py p26 ../raw                      # 그림의 입력: raw/host_policy_all_r500.csv 등(raw/README.md), plot_settings.csv, conditions.csv
python3 ../../plot_figs.py ../raw ../fig                            # fig/*.png, pdf와 raw/fig_<그림>.csv(그린 값)
```

- 정책 비용은 `ana/policy_cost.py`가 계산하고, `export_figdata.py`가 읽는다.
- perf 분해(`raw/perf_split.csv`)는 `overhead/classify.py`가 점마다 `buckets.json`을 만들고 `ana/perf_split.py`가 모은다.
- `export_figdata.py`는 `overhead/load_points.py`(부하 곡선의 점 고르기·평균)와 `overhead/cpu_split.py`(Fig. D)를 쓴다.
- `overhead/export_figdata.py`는 이 데이터를 쓴 판의 사본이고, 네 가지를 바꿨다. (`mesh-bench/overhead/export_figdata.py`의 지금 판에는 그 뒤 DSB용 설정 `dsbp`가 더해졌다.)
  - 쓰는 파일 이름: 원본은 그림의 입력을 `fig_<그림>.csv`, `fig_text.csv`라는 이름으로 쓰고, 이 사본은 `../raw/`의 이름(`host_policy_all_r500.csv`, `policy_cost_r500.csv`, `load_curve.csv`, `load_curve_overload.csv`, `host_added_over_no_sidecar.csv`, `proxy_cpu_r500.csv`, `plot_settings.csv`)으로 쓴다.
  - `host_added_over_no_sidecar.csv`: 원본은 drop·실패가 없는 점만 쓰고, 이 사본은 요청 몇 개(5% 미만)가 실패하고 drop이 없는 점도 쓰며 점의 상태 열 `status`를 더한다(`../raw/README.md`). OB에는 그런 점이 없어서 줄은 같고 `status` 열만 더해진다.
  - 이름: 이름 열의 값과 열 이름이 `measurement/`의 용어를 따른다(구성 `No sidecar`, 정책 줄 `every supported policy`, 열 `*_no_sidecar`, `conditions.csv`의 `L7 proxy path only`). 원본과 `load_points.py`, `ana/policy_cost.py`는 예전 이름(`No mesh` 등)을 쓰고, 사본이 쓸 때 바꾼다. 구성 키(`N0-nosidecar` 등)는 그대로다. 부하의 상태 `status`도 `measurement/`의 한 가지 값(`clean`, `low_rps`, `dropped`, `some_failed`, `failed`)으로 쓴다: `load_points.py`는 drop 없이 요청 몇 개가 실패한 부하도 `dropped`라 부르고, 사본은 그 부하를 `some_failed`로 쓴다.
  - `load_curve.csv`에 `proxy_ms_per_request`(요청당 proxy CPU)를 쓰지 않는다. 그림과 REPORT가 읽지 않는 열이다.
  - 지금 `../raw/`의 그림 입력 CSV와 `conditions.csv`는 이 사본이 썼다(`overhead/` 옆에 `mesh-bench/results`를 가리키는 `results` 링크를 두고 실행했다. 스크립트가 `../results/<결과>/ana`를 읽기 때문이다). `raw/fig_<그림>.csv`는 `plot_figs.py`가 그림을 그릴 때 그린 값으로 쓴다.
- `export_figdata.py`는 `plot_settings.csv`에 그림 아래 설명 문구도 쓴다. 그림 안에는 설명 글을 두지 않으므로 `../raw/plot_settings.csv`에는 `plot_figs.py`가 읽는 항목만 남겼다(`../raw/README.md`).

## 주의

- **경로:** 스크립트 안의 경로는 원래 위치를 가리킨다(`mesh-bench/...`, 세션 작업 폴더). 다시 돌리려면 각 `chain-*.sh` 앞부분의 `S`, `H`, `OV`, `R`, `G`, `C`를 바꿔야 한다.
- **비밀번호:** jet1 root 작업에 쓰는 sudo 비밀번호 파일(`helpers/.pw`)은 넣지 않았다. 단계 실행 스크립트는 그 파일이 있어야 시작하고, 끝날 때 지운다.
- **넣지 않은 것:**
  - OB 소스(microservices-demo v0.10.7)와 그것으로 빌드한 Go 서비스(`dpumesh/.build-cw/bin`)
  - Cilium chart(`cilium-1.20.4.tgz`, 공식 배포본)
- **`overhead/run.py`, `run_mi.py`:** 지금 판이다. 이 판에는 OB 측정 뒤에 쓴 선택지가 더 있다.
  - 부하 생성기 `LOADGEN`(설정하지 않으면 k6)
  - 부하 곡선 자동 멈춤 `MI_STOP_P50_MS`, `MI_STOP_P99_MS`(설정하지 않으면 꺼짐)
  - 설정하지 않으면 OB 측정 때와 같이 동작한다.
- **가장 바쁜 proxy thread:** OB 측정 때는 `summary.json`에 소수 셋째 자리까지 기록됐다. `raw/points.csv`의 `thr`는 CPU 시작·끝 기록(`snap.json`)에서 반올림 없이 다시 계산한 값이다.
