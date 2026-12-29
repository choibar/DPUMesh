# scripts: 데이터를 만든 스크립트

`dparead.py`는 raw와 그림을 만드는 script다. 그 밖의 파일은 측정에 쓴 그대로의 사본이다. 원본은 `~/microservices-demo/mesh-bench/dparead-20261206`(chain, runner, DPU 쪽)에 있다. 코드는 DPUMesh branch `test/arm-dma-pr`(`~/DPUMesh-armdma`)의 9c623b2(`DMESH_MUX_TAILS`)와 b85208a(`DMESH_EC_CURSOR`)다. 두 commit은 로컬에만 있다.

| 파일 | 하는 일 |
|---|---|
| `dparead.py` | 결과 폴더에서 `../raw`의 `dma_runs.csv`, `cursor_runs.csv`를 만들고 `../fig`의 그림을 그린다. matplotlib이 필요하다. 그림만 다시 그릴 때는 `python3 dparead.py ../raw ../fig`다 |
| `chain/run_dma.sh` | DMA benchmark 한 실험: jet2 CPU 고정, DPU `set_emu_param` 정지와 인터럽트 고정, 회차마다 `dpumesh_dpu`(CPU 1)를 새로 띄우고 `dpumesh_host`를 20 s 돌리며 두 쪽의 `/proc/stat`을 기록, 끝나면 복구. `VARS`로 비교할 구성(T E 또는 T C)을 고른다 |
| `chain/dparead-main.sh` | 실험 1을 돌렸다(`run_dma.sh`). |
| `chain/dparead-next.sh`, `chain/dparead-next2.sh` | 새 tree를 DPU에 올려 빌드하고 실험 3을 돌린다(`VARS="T C" run_dma.sh`). next.sh는 빌드 스크립트의 마지막 줄 오류로 빌드 뒤 멈췄고(REPORT 5절), next2.sh가 같은 binary로 나머지를 돌렸다 |
| `chain/push.sh`, `chain/build.sh` | jet2 tree를 DPU의 `~/DPUMesh-nodpa`로 올리고, transport·DPA kernel·proxy·`dpumesh_dpu`를 빌드한다. 바꾸는 binary는 md5 이름으로 남긴다 |
| `dpu-scripts/irq.sh` | DOCA 장치의 인터럽트를 CPU 1에 고정하고 되돌린다(`run_dma.sh`가 DPU에서 부른다) |

**사본을 읽을 때 알아 둘 것:** 세 chain 파일은 이 폴더에 없는 gRPC 실험(2, 4)도 같이 돌렸다. 그 하네스(`chain-nodpa.sh`, `overhead/`, proxy 실행 스크립트)는 `mesh-bench/results/measurement-legacy-20261208/dpa-read/scripts`에 있다.

raw와 그림을 만든 명령(폴더는 `mesh-bench/results/` 기준):

```
python3 dparead.py ../raw ../fig dma=dparead-dma-20261206 cursor=dparead-cursor-20261206
```
