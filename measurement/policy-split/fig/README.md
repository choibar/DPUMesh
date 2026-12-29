# fig: 그림마다 말하는 것과 원소의 이유

그림은 `../scripts/plot_pcost.py`가 `../raw/split_*.csv`에서 그린다(png, pdf):

```
python3 plot_pcost.py ../raw/split_ob.csv ../fig/fig_policy_split_ob ob 500,1000,2000
```

그림 안에는 설명 글을 두지 않는다.

## `fig_policy_split_ob`, `fig_policy_split_dsb`

**말하는 것:**
- mesh가 더하는 host CPU는 대부분 proxy다.
- proxy CPU에서 큰 것은 L7 파싱, runtime, networking + kernel이다. 정책 시행 자체는 4–11%다.
- 정책을 모두 켜면 주로 telemetry가 는다.
- 이 비율은 세 부하에서 ±5%p 안에서 같다.

| 원소 | 이유 |
|---|---|
| 칸 세 개 (500, 1,000, 2,000 req/s) | 나뉜 비율이 부하에 따라 바뀌지 않는다는 것을 보인다. 500 req/s는 `fig_policy_all`과 같은 부하다 |
| No sidecar 막대 | 앱 쪽 세 항목(host application, RPC library, host kernel)의 기준이다. 500 req/s에서는 mesh를 켜도 이 셋이 거의 그대로다 |
| mesh마다 L7, All | L7은 L7 경로만(L7 proxy 경로만 켠 구성), All은 정책 모두(그 mesh가 지원하는 정책을 모두 켠 구성)다. All에서 더해지는 몫(주로 telemetry)이 정책을 켠 값이다 |
| 회색 계열 세 항목 | 앱 container의 CPU다(서비스 코드, RPC 라이브러리, kernel). mesh가 없어도 드는 몫이다 |
| 색 항목 일곱 개 | mesh proxy의 CPU를 하는 일별로 나눈 것이다(networking + kernel 주황, L7 분홍, policy 진초록, telemetry 연초록, mTLS 보라, runtime 빨강, 나눌 수 없음 옅은 분홍) |
| policy 진초록, telemetry 연초록 | 같은 계열로 칠했다. 둘 다 정책 설정으로 켜지는 몫이고, 둘 중 무엇이 느는지가 보이게 색을 나눴다 |
| Proxy, not split | Cilium의 cilium-envoy는 symbol이 없어 나눌 수 없다. Cilium 막대에만 있다 |
| Kernel outside processes, Management | 어느 container에도 잡히지 않은 kernel 일, agent·control plane·kubelet 등이다. 막대 높이가 host CPU 전체(`fig_policy_all`과 같은 값)가 되게 한다 |
| 막대 위 배율 | no sidecar 대비 host CPU다. `fig_policy_all`의 숫자와 정의가 같다. 1,000·2,000 req/s에서는 mesh를 켜면 앱 쪽 CPU가 줄기 때문에, 이 배율이 proxy CPU를 다 보여 주지 않는다(REPORT 2.3) |

**뺀 것:**
- **빠진 막대:** 요청이 drop되거나 p99가 200 ms 이상인 점은 그리지 않는다. OB 2,000 req/s의 All 네 개가 여기에 해당한다. 빠진 막대는 자리도 두지 않는다. 그래서 OB (c)에는 L7만 있고, 모든 칸의 막대 폭은 같다. 값은 `../raw/split_ob.csv`에 있다.
