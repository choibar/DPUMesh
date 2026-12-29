# fig

이 측정의 그림은 논문 그림으로만 그렸다. 그림과 그 그림이 그린 값은 논문 폴더에 있다.

| 그림 | 있는 곳 | 만드는 script | 그린 값 |
|---|---|---|---|
| 부하 곡선(host CPU, p99) OB·DSB, DPUMesh와 baseline 다섯 | `paper/6.1/figure/e2e-{ob,dsb}-{cpu,p99}.pdf`, `legend-e2e.pdf` | `paper/6.1/figure/make_e2e.py` | `paper/6.1/figure/e2e-curves.csv` |
| 최대 처리량 막대 OB·DSB | `paper/6.1/figure/e2e-max-{ob,dsb}.pdf` | 〃 | `paper/6.1/figure/e2e-max.csv` |
| 호출 하나의 지연(메시지 크기별) | `paper/6.2/figure/micro-latency.pdf` | `paper/6.2/figure/make_micro.py` | `paper/6.2/figure/micro.csv` |

- **곡선의 점:** `measurement/ob/raw/README.md`의 "그림 C가 그리는 점" 규칙으로 고른다. p99 패널만 그리므로 곡선은 p99가 처음 1,000 ms에 닿는 부하에서 끝난다.
- **DPUMesh 색:** #7B2CBF이고, baseline 다섯 색은 §2.2 그림 그대로다. 이 색을 고른 기준은 다른 색들과의 ΔE가 15 이상(색각 이상 시뮬레이션 포함)이 되는 것이다.
- **`paper/6.2/figure/micro-max.pdf`:** 이 측정이 아니라 `measurement/microbench`(DPU core 하나)의 최대 처리량이다.
