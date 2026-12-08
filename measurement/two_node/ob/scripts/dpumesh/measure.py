from lab import *
from cpu_summary import node_summary, cpus_online
from experiment_config import measurement_options, quiet_options


def inventory():
    pods = kjson('get', 'pods', '-A')['items']
    specs = {n: {} for n in HOSTS + DPUS}
    for pod in pods:
        node = pod['spec'].get('nodeName')
        namespace = pod['metadata']['namespace']
        if node not in specs: continue
        role = 'app' if owns(pod, RUN_ID) else 'meshcp' if namespace in ('linkerd', 'istio-system', 'otel') else 'other' if namespace not in ('kube-system', 'kube-flannel', 'dpumesh-system') else None
        if role is None: continue
        for container in pod.get('status', {}).get('containerStatuses', []) + pod.get('status', {}).get('initContainerStatuses', []):
            if not container.get('state', {}).get('running') or not container.get('containerID'): continue
            specs[node][container['containerID'].split('://')[-1]] = dict(role=role, pod=pod['metadata']['name'], container=container['name'], kind=namespace)
    return pods, specs


def restarts(pods):
    return {p['metadata']['name']: {c['name']: c.get('restartCount', 0) for c in p.get('status', {}).get('containerStatuses', [])}
            for p in pods if owns(p, RUN_ID)}


def offset(node):
    trials = []
    for _ in range(3):
        start = time.time()
        stamp = float((lg if node == 'loadgen' else lambda command: run(node, command))("python3 -c 'import time; print(time.time())'"))
        end = time.time()
        trials.append((end - start, stamp - (start + end) / 2))
    return min(trials)[::-1]


def arm_summary(output):
    a, b = output['snaps']
    dt = b['t'] - a['t']
    hz = output['hz']
    threads = [dict(tid=tid, comm=v['comm'], cores=(v['ticks'] - a['extra']['runtime_threads'][tid]['ticks']) / hz / dt)
               for tid, v in b['extra']['runtime_threads'].items() if tid in a['extra']['runtime_threads']]
    expected = {f'dmesh-shard-{i}' for i in range(15)}
    workers_complete = all({v['comm'] for v in s['extra']['runtime_threads'].values()
                            if v['comm'].startswith('dmesh-shard-')} == expected for s in (a, b))
    return dict(workers_complete=workers_complete,
                busy=cpus_online(b['online']) - (b['cpu'][3] + b['cpu'][4] - a['cpu'][3] - a['cpu'][4]) / hz / dt,
                threads=threads, worker_cores=sum(v['cores'] for v in threads if v['comm'].startswith('dmesh-shard-')),
                rdma_delta={k: v - a['extra']['rdma'].get(k, v) for k, v in b['extra']['rdma'].items()})


def point(rate):
    require_ready()  # Recheck immediately before each point, including later sweep rates.
    plan = json.loads((ROOT / 'plan.json').read_text())
    timing = measurement_options(plan)
    warmup, duration = timing['warmup_s'], timing['measurement_s']
    tag = f'rdma-r{rate}'
    check_host_smt()
    path = ROOT / 'points' / tag
    path.mkdir(parents=True, exist_ok=False)
    pods, specs = inventory()
    save('points/' + tag + '/containers.json', specs)
    before = restarts(pods)
    save('points/' + tag + '/restarts-before.json', before)
    clocks = {n: offset(n) for n in HOSTS + DPUS + ('loadgen',)}
    config = dict(tag=tag, rate=rate, target=targets(), warmup_s=warmup, measurement_s=duration,
                  stats_interval_ms=timing['stats_interval_ms'])
    lg('cat > ' + LGROOT + '/' + tag + '.json <<\'OB_CFG\'\n' + json.dumps(config) + '\nOB_CFG')
    save('points/' + tag + '/launch.json', dict(config=config, clocks=clocks))
    print(f'Start {tag}: k6 mixed workload, {warmup}s warmup + {duration}s measured, one run', flush=True)
    pid = int(lg('cd ' + LGROOT + '; nohup python3 load.py ' + tag + '.json > ' + tag + '.driver.log 2>&1 < /dev/null & echo $!').strip())
    deadline = time.monotonic() + 15
    while True:
        phase = json.loads(lg('cat ' + LGROOT + '/' + tag + '.phase.json 2>/dev/null || echo "{}"'))
        if phase: break
        if time.monotonic() > deadline: raise RuntimeError('k6 did not publish its scenario-start marker')
        time.sleep(.1)
    t0 = phase.get('scenario_started_at', phase.get('setup_at')) - clocks['loadgen'][0]
    save('points/' + tag + '/phase.json', dict(phase=phase, pid=pid, local_t0=t0))

    def collect(node):
        times = [t0 + warmup + clocks[node][0], t0 + warmup + duration + clocks[node][0]]
        request = dict(containers=specs.get(node, {}), at=times,
                       nic='ens4f0np0' if node in HOSTS else 'enp3s0f0s0' if node in DPUS else None)
        if node in HOSTS + DPUS: request['core_interval_s']=timing['cpu_sample_interval_s']
        if node in DPUS: request.update(units=[UNIT, CRYPTO], rdma=True)
        command = 'python3 ' + (LGROOT if node == 'loadgen' else H) + '/collect.py'
        if node == 'loadgen':
            text = lg('echo ' + shlex.quote(json.dumps(request)) + ' | ' + command, timeout=warmup + duration + 20)
        else:
            text = run(node, command, data=json.dumps(request), timeout=warmup + duration + 20)
        output = json.loads(text)
        save('points/' + tag + '/snap-' + node + '.json', output)
        return output, times

    with concurrent.futures.ThreadPoolExecutor(5) as pool:
        futures = {n: pool.submit(collect, n) for n in HOSTS + DPUS + ('loadgen',)}
        wait_budget = warmup + duration + 30  # k6 gracefulStop (10 s) and SSH/setup margin
        done = json.loads(lg(f'for i in $(seq 1 {wait_budget}); do if test -f ' + LGROOT + '/' + tag + '.done.json; then cat ' +
                             LGROOT + '/' + tag + '.done.json; exit 0; fi; sleep 1; done; exit 1', timeout=wait_budget + 5))
        # Retain the measured load even if a CPU collector fails afterwards.
        save('points/' + tag + '/loadgen-done.json', done)
        if done['status'] or 'measurement_error' in done:
            save('points/' + tag + '/k6.log', lg('cat ' + LGROOT + '/' + tag + '.log'))
        if 'measurement_error' in done:
            raise RuntimeError(f"{tag}: {done['measurement_error']}")
        raw = json.loads(lg('cat ' + LGROOT + '/' + tag + '.k6.json'))
        save('points/' + tag + '/k6.json', raw)
        if timing['stats_interval_ms']:
            if 'interval_stats_error' in done:
                print(f"{tag}: interval statistics failed: {done['interval_stats_error']}", flush=True)
            else:
                save('points/' + tag + '/interval-stats.csv',
                     lg('cat ' + shlex.quote(LGROOT + '/' + tag + '.interval-stats.csv')))
        snaps = {n: f.result() for n, f in futures.items()}
    if raw.get('measure_s', duration) != duration:
        raise RuntimeError('k6 measurement duration differs from the experiment plan')
    check_host_smt()
    n = int(raw['reqs']['count'])
    errors = round(n * raw['failed']['rate']) if raw.get('failed') else 0
    dropped = int((raw.get('dropped') or {}).get('count', 0))
    hosts = {node: node_summary(snaps[node][0], specs[node]) for node in HOSTS}
    arms = {node: arm_summary(snaps[node][0]) for node in DPUS}
    after_pods = run_items('pods')
    after = restarts(after_pods)
    exits = [p['metadata']['name'] for p in after_pods if p.get('status', {}).get('phase') != 'Running' or
             any(c.get('state', {}).get('terminated') for c in p.get('status', {}).get('containerStatuses', []))]
    quiet = all(v['user_slice'] + v['other_pods_cores'] < quiet_options(plan)['main_max_cores'] for v in hosts.values())
    late = max(abs(s['t'] - at) for output, times in snaps.values() for s, at in zip(output['snaps'], times))
    transport_ready = ready()
    runtime_healthy = transport_ready and all(v['workers_complete'] for v in arms.values())
    valid = runtime_healthy and quiet and late < .15 and done['status'] == 0 and not any(out['missing'] for out, _ in snaps.values())
    record = dict(mode='rdma', offered_rps=rate, warmup_s=warmup, measurement_s=duration, recorded_requests=n,
                  recorded_rps=n / duration, success_rps=(n - errors) / duration,
                  http_errors=errors, dropped_iterations=dropped, k6_failed_rate=raw['failed']['rate'],
                  avg_ms=raw['dur']['avg'], p50_ms=raw['dur']['p(50)'], p99_ms=raw['dur']['p(99)'],
                  nodes=hosts, arms=arms, host_both=sum(v['host'] for v in hosts.values()),
                  quiet=quiet, usable=valid, runtime_healthy=runtime_healthy,
                  transport_ready_after=transport_ready, snapshot_late_s=late, phase_marker=phase,
                  restarts_before=before, restarts_after=after, exited_pods=exits,
                  k6_status=done['status'], k6_elapsed_s=done['finished_at'] - done['process_start'])
    save('points/' + tag + '/summary.json', record)
    print(f"{tag}: {record['success_rps']:.1f} success RPS, p50={record['p50_ms']:.3f}ms p99={record['p99_ms']:.3f}ms, "
          f"Host={record['host_both']:.2f}, errors={errors} dropped={dropped}, quiet={quiet} usable={valid}", flush=True)
    return record
