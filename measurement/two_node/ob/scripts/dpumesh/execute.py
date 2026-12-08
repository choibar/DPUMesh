"""One isolated DPUMesh OB sweep; never retry a timed point."""
from lab import *
import fcntl
import traceback
from quiet import wait_quiet
from deploy import deploy
from frontend_build import build_frontend
from measure import point
from network import load_network, validate_network
from ob_config import replicas_by_node
from experiment_config import runtime_environment, measurement_options


def capture(label):
    pods = run_items('pods')
    save(label + '-pods.json', pods)
    save(label + '-events.json', kjson('get', 'events', '-n', NS))
    def one(pod):
        name = pod['metadata']['name']
        for container in pod.get('spec', {}).get('containers', []):
            save(label + '/' + name + '-' + container['name'] + '.log',
                 kube('logs', name, '-n', NS, '-c', container['name'], '--tail=250', check=False, timeout=20))
    parallel(one, pods)


def prepare():
    validate_orchestrator()
    assert not (ROOT / 'state.json').exists()
    lg('hostname; test -x ' + shlex.quote(K6))
    validate_control_plane(lg)
    validate_network(load_network(ROOT / 'network.yaml'), HOSTS, run, kube)
    kube('get', 'namespace', NS)
    require_available(kjson, json.loads((ROOT / 'manifest-rdma.json').read_text())['items'])
    from sf import preflight, verify_dpu_tls
    for node in HOSTS:
        verify_dpu_tls(node)
    sf_setup = json.loads((ROOT / 'plan.json').read_text()).get('sf_setup', {})
    if sf_setup.get('enabled'):
        from sf_setup import provision
        provision(sf_setup)
    checks = preflight()
    print('Building the OB frontend on jet2 from the current DPUMesh Go integration', flush=True)
    frontend = build_frontend(REPO, access.remote, ACCOUNTS['app_user'], APP_HOME, FORK, HOST_BUILD,
                              timing_patch=ROOT / 'frontend_timing.patch' if RECOMMENDATION_TIMING else None)
    state = dict(stage='preparing', knobs=[], started=[], agent_dropins=[], added_ip=False, resources_started=False,
                 started_utc_s=time.time())
    save('state.json', state)
    save('run-paths.json', dict(host=H, dpu=D, loadgen=LGROOT, host_knobs=KNOBS_STATE))
    state_lock = threading.Lock()
    prebuilt_apps = ('checkoutservice', 'productcatalogservice', 'shippingservice')
    app_source = FORK + '/dpumesh/.build-cw/bin/'
    app_hashes = dict((line.split()[1].rsplit('/', 1)[-1], line.split()[0])
                      for line in run('jet2', 'sha256sum ' +
                                      ' '.join(shlex.quote(app_source + name) for name in prebuilt_apps)).splitlines())
    app_hashes['frontend'] = hashlib.sha256(frontend).hexdigest()

    def prepare_host(node):
        binary_cache(node, 'stage', destination=H, entries=[
            dict(source='/opt/dpumesh-dsb-sweep-20261201/' + name, path=name, cached=True)
            for name in ('bin', 'lib')
        ] + [dict(source=HOST_BUILD + '/' + name, path=name, cached=True)
             for name in ('lib', 'grpc')])
        digest = run(node, 'sha256sum ' + H + '/lib/libdpumesh.so.6').split()[0]
        assert digest == checks[node], 'Host SF library changed after preflight'
        for name in ('frontend', *prebuilt_apps):
            sha = app_hashes[name]
            hit = binary_cache(node, 'has', sha=sha, mode=0o555)
            if not hit:
                payload = frontend if name == 'frontend' else access.remote('jet2', 'cat ' + shlex.quote(app_source + name))
                binary_cache(node, 'install', sha=sha, mode=0o555, data=payload)
            binary_cache(node, 'link', sha=sha, mode=0o555, destination=H + '/bin/' + name)
        for name in ['knobs.py', 'collect.py', 'nodesnap.py', 'pin_arm.py']:
            put(node, H + '/' + name, (ROOT / name).read_bytes())
        if RECOMMENDATION_TIMING and node in replicas_by_node(CONFIG['services']['recommendationservice']):
            source = FORK + '/src/recommendationservice/recommendation_server.py'
            overlay = H + '/recommendation_server.py'
            run(node, shlex.join(['patch', '--batch', '--forward', '--fuzz=0',
                                 '--output', overlay, source]) + ' >&2',
                data=(ROOT / 'recommendation_timing.patch').read_bytes())
            run(node, shlex.join(['chmod', '0644', overlay]))
            put(node, H + '/recommendation_timing.py', (ROOT / 'recommendation_timing.py').read_bytes())
        hashes = run(node, 'sha256sum ' + H + '/bin/{frontend,checkoutservice,productcatalogservice,shippingservice} ' + H + '/lib/libdpumesh.so.6')
        # Persist restoration ownership before mutating CPU settings. Only
        # the journal write is serialized; remote work runs independently.
        with state_lock:
            state['knobs'].append(node)
            save('state.json', state)
        run(node, shlex.join(['python3', H + '/knobs.py', 'apply', KNOBS_STATE]))
        return node, hashes

    # parallel() joins all tasks, including on failure, before cleanup starts.
    binaries = dict(parallel(prepare_host, HOSTS))
    check_host_smt()
    save('application-binaries.json', binaries)
    save('binary-provenance.json', dict(sha256=checks, host_build=HOST_BUILD, dpu_runtime=DPU_RUNTIME))
    lg(shlex.join(['mkdir', LGROOT]))
    for name in ['load.py', 'k6_interval_stats.py', 'experiment_config.py', 'collect.py',
                 'nodesnap.py', 'boutique.js', 'workload.js', 'accounts.py', 'accounts.json']:
        # This sends a file as stdin without exposing credentials or relying
        # on shell interpolation of its contents.
        lg('cat > ' + shlex.quote(LGROOT + '/' + name), data=(ROOT / name).read_bytes())
    timing = measurement_options(json.loads((ROOT / 'plan.json').read_text()))
    lg('cd ' + LGROOT + '; ' + shlex.quote(K6) + ' inspect '
       '-e TARGET=http://127.0.0.1 -e RATE=100 -e OB_CONTINUOUS_LOAD=1 '
       f'-e WARM_S={timing["warmup_s"]} -e MEASURE_S={timing["measurement_s"]} '
       '-e OUT=- workload.js')
    state['stage'] = 'prepared'
    save('state.json', state)


# The staging paths are per run, but CPU settings and DPU units are shared.
validate_orchestrator()
sweep_lock = (pathlib.Path(LOADGEN_HOME) / '.dpumesh-ob-sweep.lock').open('a')
try:
    fcntl.flock(sweep_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    raise SystemExit('Another DPUMesh OB sweep is active on rapids4')

try:
    prepare()
    wait_quiet('before-deploy')
    deploy()
    wait_quiet('before-sweep')
    plan = json.loads((ROOT / 'plan.json').read_text())
    expected_env = runtime_environment(plan)
    for node in DPUS:
        env = json.loads((ROOT / (node + '-runtime-env.json')).read_text())
        assert env['DMESH_BUSY_POLL'] == env['DPUMESH_WAIT_DIAG'] == env['DPUMESH_DPA_FENCE_STATS_MS'] == '0'
        assert env['DMESH_NUM_WORKERS'] == '15' and env['PROXY_CPUS'] == '1-15'
        assert env['DMESH_FUNCTIONS'] == 'host-sf' and env['DMESH_PEER_REGISTRATION'] == '1'
        assert 'DMESH_LATENCY_DIR' not in env
        assert env['LINKERD2_PROXY_LOG']=='off'
        for key, value in expected_env.items():
            assert env[key] == value, f'{node}: {key} differs from the experiment plan'
        assert env.get('DMESH_QDELAY') == expected_env.get('DMESH_QDELAY'), f'{node}: queue delay probe differs from the experiment plan'
        assert run(node,'sysctl -n kernel.perf_user_access').strip()=='1'
    save('rdma-verification.json', dict(workers=15, cpus='1-15', busy_poll=0, wait_diag=0, fence_stats_ms=0,
                                      pod_identity='host-sf', dra_driver=FUNCTION_DRIVER,
                                      profiling=False, readiness=require_ready()))
    rates = plan['rates']
    stop_fail_rate = plan.get('stop_fail_pct', 5) / 100
    hit_p50 = hit_p99 = False
    for rate in rates:
        check_publication()
        record = point(rate)
        check_publication()
        reasons = []
        app_failed = record['restarts_before'] != record['restarts_after'] or record['exited_pods']
        if record['http_errors'] and record['k6_failed_rate'] >= stop_fail_rate:
            reasons.append('HTTP failure')
        # The report tracks each latency threshold across the whole curve.
        hit_p50 |= record['p50_ms'] >= 500
        hit_p99 |= record['p99_ms'] >= 1000
        if hit_p50 and hit_p99: reasons.append('p50>=500ms and p99>=1000ms reached during the sweep')
        if record['k6_status']: reasons.append('k6 failed')
        if not record['runtime_healthy']: reasons.append('DPU transport or worker lost')
        if reasons:
            save('stop-reasons.json', dict(rate=rate, reasons=reasons, measurement_usable=record['usable']))
            if app_failed or record['http_errors'] or not record['runtime_healthy']:
                capture('stopped-r' + str(rate))
            print('Stopping higher loads: ' + ', '.join(reasons), flush=True)
            break
        if not record['usable']:
            print('Point retained as collection-excluded without retry', flush=True)
            wait_quiet('after-' + str(rate))
        time.sleep(measurement_options(json.loads((ROOT / 'plan.json').read_text()))['between_points_s'])
    else:
        save('stop-reasons.json', dict(rate=rates[-1], reasons=['reached requested upper bound']))
except BaseException:
    save('execution-error.txt', traceback.format_exc())
    try:
        state_path = ROOT / 'state.json'
        if state_path.exists() and json.loads(state_path.read_text()).get('resources_started'):
            capture('execution-failure')
    except Exception:
        save('capture-error.txt', traceback.format_exc())
    raise
finally:
    try:
        stop_publication()
    finally:
        if (ROOT / 'state.json').exists():
            # Default adapter passes credentials through an anonymous FD.
            # Private adapters retain their existing subprocess behavior.
            cleanup_runner = getattr(access, 'run_cleanup', subprocess.run)
            try:
                cleanup_runner([sys.executable, str(ROOT / 'cleanup.py')],
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=True)
            except subprocess.CalledProcessError as error:
                if error.output:
                    save('cleanup-error.log', error.output)
                raise
            print('Experiment-owned runtime and Host settings restored', flush=True)
