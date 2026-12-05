# scripts: 두 노드 client/server 측정에 쓴 스크립트

`../raw`의 데이터와 `../fig`의 그림을 다시 만드는 데 필요한 스크립트의 사본이다. 원래 위치는 `microservices-demo/mesh-bench/overhead/`이고, 스크립트가 서로를 같은 폴더에서 부르므로 `overhead/`에 그대로 모았다.

| 파일 | 하는 일 |
|---|---|
| `overhead/fortio-bench/` | Istio 공식 benchmark chart(`istio/tools` `perf/benchmark`, commit 110966d0)의 사본. `SOURCE.txt`에 출처. `runner.py.orig`는 공식 runner(`runner/runner.py`)의 사본이다. 실행하지 않고, 설계 5절의 Fortio 명령과 flag의 출처로 둔다 |
| `overhead/mk_fortio.py` | 공식 chart를 공식 `setup_test.sh`의 flag로 render하고, 설계 5절의 변경만 더한다. 정책 객체(`mk.py`의 정책 단계와 같은 객체, 대상만 fortioserver) |
| `overhead/run_cs2n.py` | 측정 runner: 구성마다 새로 배포, 정책 적용과 확인(evidence), 점마다 모든 client pod에서 `fortio load`를 동시에 실행하고 두 서버의 CPU 기록(`nodesnap.py`) |
| `overhead/run_cs2n.sh` | launcher: 두 서버의 CPU 설정(SMT off, 2.3 GHz, uncore 고정, C6/C6P off)과 복원, ambient·Cilium 설치와 제거, 계획 파일 실행 |
| `overhead/run_2n.py`, `nodesnap.py`, `lib2n.sh`, `node2n.sh`, `mesh2n.sh`, `run.py`, `run_mi.py`, `mk2n.py`, `cpu.sh` | 두 노드 OB·DSB 측정의 부분 중 이 측정이 그대로 쓰는 것(CPU snapshot, 노드 설정, mesh 설치) |
| `overhead/istio.yaml`, `istio-ambient-2n.yaml`, `cilium-*.yaml` | mesh 설치 값(지금까지의 측정과 같다) |
| `overhead/cap_cs2n.py` | 점마다 한 줄 요약(`ActualQPS`, 지연, 서버마다 host, 가장 바쁜 thread): 0b·0c의 결정에 썼다 |
| `overhead/export_cs2n.py` | 결과 폴더 → `../raw`의 CSV(측정값과 그림의 입력. 그림마다 그린 값 `fig_<그림>.csv`는 `plot_figs_cs2n.py`가 쓴다) |
| `overhead/tables_cs2n.py` | `../raw`의 CSV → 보고서(`../report/REPORT.md`) 3절의 표(markdown, 읽기 위해 이 단계에서만 반올림) |
| `plans/` | launcher에 준 단계별 계획 파일(0a, 0b, 0c, 본 측정) |

그림 그리기는 `measurement/plot_figs_cs2n.py`다. 그림을 그리면서 그림마다 그린 값을 `../raw/fig_<그림>.csv`로 쓴다.

## 측정 순서

결과 폴더는 `microservices-demo/mesh-bench/results/cs2n-20261117-noc6/`다.

| 순서 | 계획 | 결과 | 내용 |
|---|---|---|---|
| 0a | `plans/p0a.sh` | `check` | no sidecar, 호출 하나씩과 5,000 calls/s(1 KiB): pod 위치, 노드를 건너는 패킷, Fortio가 부하를 지키는지 |
| 0b | `plans/p0b-s1.sh`, `p0b-s23.sh`, `p0b-s3rep.sh` | `cap/s1`, `s2`, `s3`, `s3-r2`, `s3-r3` | 가장 무거운 점(10,000 calls/s, 16 KiB, 정책 모두)에서 server pod 수: 1·2개는 sidecar thread가 0.8 core 이상, 3개는 세 번 모두 아래 |
| 0c | `plans/p0c-1x2.sh`, `p0c-step2.sh` | `wp/amb-*` | ambient waypoint: 1 × 2를 jet2와 jet1에 두고 비교(jet1이 0.66 core 쌌다), 1 × 2가 막힌 점에서 1 × 4와 2 × 4 |
| 1 | `plans/p1-main.sh`, `p1b-amb-cil.sh`, `p1c-cil-l7.sh` | `main` | 본 측정: 9개 구성 × 3개 크기 × (호출 하나씩 + 4개 부하). `p1-main.sh`는 sidecar 쪽 5개 구성 뒤에 멈췄고(다른 세션이 rig를 씀), `p1b-amb-cil.sh`가 ambient와 Cilium을 이어 쟀다. `p1c-cil-l7.sh`는 Cilium L7 경로만을 다시 잰 것이다(REPORT 데이터 절) |

## 측정값에서 그림까지

```
python3 overhead/export_cs2n.py <results>/cs2n-20261117-noc6 ../raw    # raw의 측정값과 그림의 입력
python3 ../../../plot_figs_cs2n.py ../raw ../fig                         # 그림, raw/fig_<그림>.csv(그린 값)
python3 overhead/cap_cs2n.py <results>/cs2n-20261117-noc6/main          # 점마다 한 줄
python3 overhead/tables_cs2n.py ../raw                                   # 보고서의 표
```

## 주의

- **경로:** 스크립트 안의 경로는 원래 위치를 가리킨다.
- **비밀번호:** jet1의 root 작업은 sudo 비밀번호 파일(`helpers/.pw`, 실행 중에만 있고 끝나면 지운다)로 한다. 비밀번호는 넣지 않았다.
- **launcher 시작:** 다른 측정이 도는지 볼 때 `run_cs2n.sh`라는 글자가 든 명령을 다른 측정으로 본다. 복사(`cp`)와 실행을 한 명령에 넣지 말고 따로 한다.
