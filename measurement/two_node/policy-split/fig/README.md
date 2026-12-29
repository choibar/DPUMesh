# fig: 그림마다 말하는 것과 원소의 이유

그림은 `../scripts/plot_pcost.py`가 `../raw/split_*.csv`에서 그린다(`../scripts/README.md`). 그림 안에는 설명 글을 두지 않는다.

## `fig_policy_split_ob`, `fig_policy_split_dsb`

**말하는 것:**
- 노드 하나(`measurement/policy-split`)와 같은 분해를 두 노드(frontend 서버(jet1), backend 서버(jet2))에서 했다.
- proxy CPU 안의 비율은 노드 하나와 ±3%p 안에서 같다.
- 예외는 Istio ambient의 networking + kernel로, 4–5%p 높다.

원소와 색은 노드 하나의 그림과 같다(`../../../policy-split/fig/README.md`). 다른 점은 아래뿐이다.

| 원소 | 이유 |
|---|---|
| 막대 = 두 서버 합 | 원래 두 노드 그림(`two_node/{ob,dsb-patch}/fig/fig_policy_all`)과 같은 값이다. 서버별 값은 raw의 `server` 열에 있다 |
| y축 (both servers) | 두 서버 합이라 노드 하나 그림보다 높다 |
| 막대 아래 라벨 | No sidecar는 mesh를 쓰지 않는 구성, L7은 L7 경로만(L7 proxy 경로만 켠 구성), All은 정책 모두(그 mesh가 지원하는 정책을 모두 켠 구성)다 |

**뺀 것:**
- **빠진 막대:** drop·실패·container 재시작이 있거나 p99가 200 ms 이상인 점이다. OB Cilium All 2,000 req/s 하나이고, 자리도 두지 않는다.
- **부하 곡선 확인 그림:** 이번 점이 원래 부하 곡선 위에 있는지 본 확인용 그림이다. 시스템에 대해 말하는 바가 없어 이 폴더에서 뺐다. 결과는 REPORT 2.1에 숫자로 있다(18점, host CPU −2.5~+2.1%). 그림은 `mesh-bench/results/measurement-legacy-20261125/two_node-policy-split/`에 있다.
