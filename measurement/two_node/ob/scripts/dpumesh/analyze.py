"""Offline OB sweep tables and historical-baseline comparisons."""
import csv
import hashlib
import json
import math
from pathlib import Path
import sys

import matplotlib
from ob_config import replicas_by_node

matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

ROOT = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(__file__).resolve().parent
RAW = Path('measurement/two_node/ob/raw')
# The runner copies this analyzer into the sweep directory.
BASE = next((root / RAW for root in (*Path(__file__).resolve().parents, Path.cwd(), *Path.cwd().parents)
             if (root / RAW / 'load_curve.csv').is_file()), None)
if BASE is None:
    raise SystemExit('Run the analyzer from a DPUMesh checkout with the historical OB data')


def write_csv(name, rows):
    if not rows: return
    with (ROOT / name).open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


rows = []
for path in sorted((ROOT / 'points').glob('*/summary.json')):
    value = json.loads(path.read_text())
    normal = (value['usable'] and not value['http_errors'] and not value['dropped_iterations'] and
              not value['exited_pods'] and value['restarts_before'] == value['restarts_after'] and
              .95 <= value['success_rps'] / value['offered_rps'] <= 1.05)
    rows.append(dict(offered_rps=value['offered_rps'], success_rps=value['success_rps'],
                     completed_rps=value['recorded_rps'], avg_ms=value['avg_ms'], p50_ms=value['p50_ms'], p99_ms=value['p99_ms'],
                     host_cores=value['host_both'], source_host_cores=value['nodes'].get('jet1', {}).get('host', math.nan),
                     destination_host_cores=value['nodes']['jet2']['host'],
                     source_arm_workers=value['arms'].get('jet1dpu', {}).get('worker_cores', math.nan),
                     destination_arm_workers=value['arms']['jet2dpu']['worker_cores'],
                     source_arm_total=value['arms'].get('jet1dpu', {}).get('busy', math.nan), destination_arm_total=value['arms']['jet2dpu']['busy'],
                     http_errors=value['http_errors'], dropped_iterations=value['dropped_iterations'],
                     restarted=value['restarts_before'] != value['restarts_after'], exited_pods=','.join(value['exited_pods']),
                     quiet=value['quiet'], usable=value['usable'], eligible=normal,
                     snapshot_late_s=value['snapshot_late_s'], source=str(path.relative_to(ROOT))))
rows.sort(key=lambda v: v['offered_rps'])
write_csv('dpumesh.csv', rows)
with (BASE / 'load_curve.csv').open() as stream:
    historical = list(csv.DictReader(stream))
pairs = []
for row in rows:
    baseline = next((v for v in historical if v['mesh'] == 'Linkerd' and v['policies'] == 'base' and float(v['rate_rps']) == row['offered_rps']), None)
    if baseline is None: continue
    pair = dict(offered_rps=row['offered_rps'], historical_linkerd_runs=int(baseline['runs']),
                historical_linkerd_status=baseline['status'], dpumesh_eligible=row['eligible'],
                linkerd_success_rps=float(baseline['achieved_rps']), dpumesh_success_rps=row['success_rps'])
    for key, old in [('p50_ms', 'p50_ms'), ('p99_ms', 'p99_ms'), ('host_cores', 'host_cores'),
                     ('source_host_cores', 'host_cores_jet1'), ('destination_host_cores', 'host_cores_jet2')]:
        a, b = float(baseline[old]), row[key]
        pair['linkerd_' + key] = a
        pair['dpumesh_' + key] = b
        pair[key + '_change_percent'] = 100 * (b / a - 1) if a else None
    pairs.append(pair)
write_csv('comparison.csv', pairs)

plt.rcParams.update({'font.size': 10, 'pdf.fonttype': 42, 'svg.fonttype': 'none'})
colors = {'No sidecar': '#555555', 'Linkerd': '#2C7BE5', 'Istio sidecar': '#F26436',
          'Istio ambient': '#12AD84', 'Cilium': '#E9A100'}
purple = '#9B3E96'


def export(fig, stem):
    for extension in ['png', 'pdf']:
        fig.savefig(ROOT / (stem + '.' + extension), dpi=180, bbox_inches='tight')
    plt.close(fig)


if rows:
    with (BASE / 'fig_load.csv').open() as stream: original = list(csv.DictReader(stream))
    fig, axes = plt.subplots(2, 2, figsize=(12, 8.5), layout='constrained')
    panels = [('(b)', 'source_host_cores', 'Source Host (jet1)', 'CPU core equivalents', 16),
              ('(a)', 'destination_host_cores', 'Destination Host (jet2)', 'CPU core equivalents', 16),
              ('(c)', 'p50_ms', 'p50 latency', 'Latency (ms)', 500),
              ('(d)', 'p99_ms', 'p99 latency', 'Latency (ms)', 1000)]
    for ax, (panel, key, title, ylabel, top) in zip(axes.flat, panels):
        for mesh, color in colors.items():
            points = [v for v in original if v['panel'] == panel and v['mesh'] == mesh]
            ax.plot([float(v['x_achieved_rps']) / 1000 for v in points], [float(v['y']) for v in points],
                    color=color, lw=1.25, marker='o', ms=2.5, label=mesh)
            hollow = [v for v in points if v['hollow'] == 'yes']
            ax.scatter([float(v['x_achieved_rps']) / 1000 for v in hollow], [float(v['y']) for v in hollow],
                       s=18, facecolor='white', edgecolor=color, zorder=3)
        ax.plot([v['success_rps'] / 1000 for v in rows], [v[key] if v['eligible'] else math.nan for v in rows],
                color=purple, lw=2, marker='D', ms=4, label='DPUMesh (one run)')
        bad = [v for v in rows if not v['eligible']]
        ax.scatter([v['success_rps'] / 1000 for v in bad], [v[key] for v in bad], color=purple, marker='x', s=50, zorder=5)
        visible_top = max(top, max((v[key] for v in rows), default=0) * 1.08) if 'ms' in key else top
        ax.set(title=title, ylabel=ylabel, xlabel='Achieved success throughput (K requests/s)', ylim=(0, visible_top))
        ax.grid(alpha=.25)
    axes[0, 0].legend(fontsize=8)
    fig.suptitle('Online Boutique: historical L7 baselines vs current inter-node DPUMesh', fontsize=12)
    fig.supxlabel('Historical baselines: original builds/windows; DPUMesh: 5 s warmup + 30 s measurement, one attempt per load.\n'
                  'Host CPU excludes ARM/DPA. Purple crosses: excluded/failed attempts. Hollow baseline points retain original error/drop status.\n'
                  'Different transport/runtime and measurement conditions: descriptive comparison; no causal speedup or capacity claim.', fontsize=8)
    export(fig, 'comparison')

    fig, axes = plt.subplots(1, 3, figsize=(14, 4.7), layout='constrained')
    for node, color, label in [('source', '#0072B2', 'Source DPU'), ('destination', '#D55E00', 'Destination DPU')]:
        for ax, metric in [(axes[1], 'arm_workers'), (axes[2], 'arm_total')]:
            ax.plot([v['offered_rps'] / 1000 for v in rows],
                    [v[node + '_' + metric] if v['eligible'] else math.nan for v in rows],
                    color=color, marker='o', ms=3, label=label)
            bad = [v for v in rows if not v['eligible']]
            ax.scatter([v['offered_rps'] / 1000 for v in bad], [v[node + '_' + metric] for v in bad], color=color, marker='x', s=45)
    axes[0].plot([v['offered_rps'] / 1000 for v in rows], [v['success_rps'] / 1000 for v in rows], color=purple, marker='D', ms=4)
    attempted_top = max(v['offered_rps'] for v in rows) / 1000
    axes[0].plot([0, attempted_top], [0, attempted_top], color='grey', ls=':', lw=1)
    axes[0].set(title='DPUMesh HTTP success throughput', ylabel='Achieved throughput (K requests/s)')
    for ax, title, limit in [(axes[1], 'ARM proxy workers (15 per DPU)', 15), (axes[2], 'Whole DPU ARM CPU', 16)]:
        ax.set(title=title, ylabel='CPU core equivalents', ylim=(0, 16.8))
        ax.axhline(limit, color='grey', ls='--', lw=1)
        ax.legend(fontsize=8)
    for ax in axes:
        ax.set(xlabel='Offered load (K requests/s)', xlim=(0, max(.15, attempted_top * 1.1)))
        ax.grid(alpha=.25)
    fig.suptitle('DPUMesh Online Boutique — one attempt per offered load, busy_poll=0', fontsize=12)
    fig.supxlabel('CPU is the 30 s interval scheduled from the k6 setup lifecycle marker. Crosses show excluded/failed points.\n'
                  'Whole-DPU CPU includes OS / other tasks; worker CPU sums 15 shard threads. DPA execution time is not measured.', fontsize=8)
    export(fig, 'throughput-arm')

stop = json.loads((ROOT / 'stop-reasons.json').read_text()) if (ROOT / 'stop-reasons.json').exists() else None
failure_path = ROOT / 'failure-analysis.json'
failure = json.loads(failure_path.read_text()) if failure_path.exists() else None
plan_path = ROOT / 'plan.json'
plan = json.loads(plan_path.read_text()) if plan_path.exists() else {}
placement = '배치: ' + ', '.join(f'{name}={count}@{node}'
                                  for name, entry in plan.get('config', {}).get('services', {}).items()
                                  for node, count in replicas_by_node(entry).items())
identity = 'Host SF: ' + ', '.join(f'{node}={count}' for node, count in plan.get('sf_per_node', {}).items() if count)

report = ['Online Boutique inter-node DPUMesh sweep', '',
          f'실제 timed point {len(rows)}개, 유효점 {sum(r["eligible"] for r in rows)}개. 각 부하1회이며 재시도/대체표본 없음.',
          placement,
          identity + '; Redis는 일반TCP다. DPU별15workers CPU1–15, control/dispatcher CPU0.',
          'DMESH_BUSY_POLL=0, WAIT_DIAG=0, DPA fence statistics=0, perf/요청별 latency profiling 없음, inline IPsec 사용.',
          '기존 boutique.js 파일을 그대로 사용한다. wrapper는 setup 때 시각 marker를1회 기록하며 요청 mix를 바꾸지 않는다.',
          '요청 부하(RPS): ' + ', '.join(map(str, plan.get('rates', [100, 250, 500] + list(range(1000, 10001, 250))))) +
          '. 오류/drop/재시작/완료율95%미달/지연기준에서 중단한다.',
          '각 점5초warmup+30초main. k6 원래의10초 gracefulStop이 있어 main cohort의 늦은 완료가 summary에 들어갈 수 있다.',
          'Host/ARM CPU는 setup marker+5~35초에 수집했다. marker와 scenario scheduler 사이의 세부 지연은 별도 계측하지 않았다.',
          'snapshot lateness와 clock offset/RTT를 각 point에 보존했다. 이 결과는 개별요청의 정밀 critical-path profile이 아니다.',
          'Host CPU=/proc/stat busy-user.slice, ARM total=idle+iowait 제외, ARM workers=15shard thread CPU 합이다.',
          '', '중단 관측: ' + json.dumps(stop, ensure_ascii=False), '',
          '| offered RPS | success RPS | p50 ms | p99 ms | source/destination Host cores | source/destination ARM workers | 상태 |',
          '|---:|---:|---:|---:|---|---|---|']
for row in rows:
    report.append(f"|{row['offered_rps']}|{row['success_rps']:.2f}|{row['p50_ms']:.3f}|{row['p99_ms']:.3f}|"
                  f"{row['source_host_cores']:.3f}/{row['destination_host_cores']:.3f}|"
                  f"{row['source_arm_workers']:.3f}/{row['destination_arm_workers']:.3f}|{'유효' if row['eligible'] else '제외/중단'}|")
report += ['', '기존 baseline과의 차이',
           '기존 OB baseline은2초warmup+13초latency, CPU2.5–10초 구간이고, 일부 부하의 결과는 최대3회 평균이다.',
           '이번은5초warmup+30초latency/CPU, 각부하1회다. 각frontend에서 상품/장바구니/결제 smoke를 수행한 후 시작했다.',
           '부하생성기는 frontend별NodePort(30391부터)를 사용했다. 원래baseline은frontend ClusterIP route를 사용했다.',
           'Host-built runtime과 설정된 앱 UID/GID를 사용하며 chroot 대신 read-only host경로mount로 device-plugin 등록socket을 보존했다.',
           '동일k6 task mix를 사용하며 Pod 배치는 plan.json에 기록한다. 현재nativeHost ABI6/Service VIP policy/inlineIPsec을 사용했다.',
           '과거baseline과 OS/runtime/transport/정책 범위가 달라 차이를 RDMA만의 효과나 통계적 유의성으로 주장하지 않는다.',
           'comparison.csv는 같은 offered load의 과거Linkerd L7 값과 대조한다. baseline의 status/runs와 신규유효여부를 함께 기록했다.',
           '기존 오류/재시작을 순수 CPU saturation으로 부르지 않는다. 실제중단point와 raw로그를 확인한다.',
           '', '산출물: plan/manifest/topology/routes, points/*/k6.json/로그/summary/CPU snapshots, dpumesh.csv, comparison.csv,',
           'comparison.png/pdf, throughput-arm.png/pdf, stop-reasons.json, cleanup/restoration 검증.',
           '실험 namespace/runtime/crypto/feed/Host CPU knobs/agent slots/임시 IP는 종료 후 복구했다. commit/push 없음.']
if failure:
    report += ['', '100 RPS 중단 분석',
               '이 점은 수집 기준(quiet/시각/프로세스 종료 상태)을 통과했지만 workload 정상성 기준을 통과하지 못했다.',
               'HTTP 성공 처리량88.77RPS, dropped iterations283, p50 888.26ms/p99 9318.27ms다. 상위 부하는 실행하지 않았다.',
               '이는 이번 구성의 비정상 관측점이며 DPUMesh 최대 처리량이나 CPU saturation 수치로 사용하지 않는다.',
               'frontend에 GetAds DeadlineExceeded가 기록됐다. 이 앱은 광고 RPC 오류를 경고로 처리하고 HTTP200을 반환할 수 있다.',
               '따라서 HTTP실패0은 모든 하위RPC의 성공을 뜻하지 않는다. GetAds의소스상 deadline은100ms다.',
               '보존한로그는 container별 마지막250줄이라 전체 RPC오류 수를 복원하지 못하며 failure-analysis.json에 부분집합임을 기록했다.',
               'frontend 자체 request-complete 로그의 took_ms에서도 긴 지연이 확인돼 k6 histogram만의 현상은 아니다.',
               'Host합1.22cores, ARM workers source0.739/destination0.692cores로 평균CPU포화의 근거가 없다.',
               '현재invocation만 분리하면 양단RDMA_BOOTSTRAP_READY는각15개이며 Rust L7/RDMA datapath WARN/ERROR 및lane재생성은관측되지 않았다.',
               '기존unit명의journal에는앞선preflight invocation도포함돼 원시전체와 *-current.log를 함께 보존했다.',
               '이는 동시nativeRPC/응답진행·언어binding·서비스호출경로의지연을 우선조사할 근거지만, 특정대기점이나DPA원인까지확정한profile은아니다.',
               '가장 구체적인 추가단서: main시작전H2D DPA thread할당은 source190/destination202개였고 destination은main중217개가됐다.',
               '이는 process별nativechannel10/21개와 다른 flow별thread 수다. 기록구간에해당thread release는없었다.',
               'common/dpa.c의pool할당과device/dpa_kernel.c의run_dma_manager 경로는 flow별descriptor polling/retrigger를 사용한다.',
               '기존동일장비진단의사용가능EU190개 기준으로는H2D만으로여유가없거나초과하며각DPU의reverse-DMA15/peer-RDMA15작업도공유된다.',
               '따라서DPA실행자원·idle-polling경합이강한후보다. 이번실험은DPAprofile/A-B개입을하지않아인과적기여율이나최종원인으로확정하지않는다.',
               '단일요청smoke50개는통과했다. 추가timed재측정·부하확대·busy-poll변경은 하지 않았다.']
(ROOT / 'report.ko.txt').write_text('\n'.join(report) + '\n')
print(f'Analyzed {len(rows)} timed points; {sum(r["eligible"] for r in rows)} eligible; comparison artifacts saved')
