#!/usr/bin/env python3
"""Prepare an isolated W15 Online Boutique sweep; --run executes it."""
import argparse
import copy
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent / 'dpumesh'))
from ob_config import load_config, counts_per_node, experiment_hosts, replicas_by_node, LOADGEN

from cluster import CONTROL_PLANE, API_ENDPOINT
from bench_namespace import NAMESPACE
from uuid import uuid4
from controller_host import validate_orchestrator, ORCHESTRATOR
from network import load_network
from experiment_config import resolve_experiment, plan_options, runtime_environment

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--output', required=True, type=Path)
parser.add_argument('--config', type=Path, default=Path(__file__).resolve().parents[1] / 'config_inter.yaml',
                    help='Pod placement and experiment YAML (default: measurement/two_node/ob/config_inter.yaml)')
parser.add_argument('--access-module', type=Path, default=Path(__file__).resolve().parent / 'dpumesh/ssh_access.py',
                    help='Private Python module exposing remote(node,cmd,data,timeout,check)->bytes; credentials stay outside results')
parser.add_argument('--run', action='store_true', help='Execute setup, the single sweep, and restoration')
parser.add_argument('--setup-sf', action='store_true',
                    help='Provision the OB DeviceClass, DRA permissions and host services before the sweep')
parser.add_argument('--sf-dra-kit', default='/opt/dpumesh-ob-sf-support-1205-0541',
                    help='Host directory containing the DRA binary, selected-functions and TLS files')
parser.add_argument('--replace-sf-dra', action='store_true',
                    help='With --setup-sf, allow replacing the known previous OB DRA service if idle')
parser.add_argument('--rates', nargs='+', type=int,
                    default=None,
                    help='Override YAML offered RPS points (strictly increasing positive integers)')
parser.add_argument('--stop-fail-pct', type=float, default=5,
                    help='Stop at this HTTP failure percentage (0 means any failure; default: 5)')
parser.add_argument('--host-build', default=None,
                    help='On each Host: SF build with lib/libdpumesh.so.6 and grpc/libdpumesh_stream.so')
parser.add_argument('--dpu-runtime', default=None,
                    help='On each DPU: current per-node runtime with SF-enabled proxy, mocks, lib/ and crypto owner')
parser.add_argument('--dpa-mux', type=int, default=None,
                    help='Forward DPA session-thread capacity (default: 64; 0: connection-per-thread)')
parser.add_argument('--autoscale', action=argparse.BooleanOptionalAction, default=None,
                    help='Enable load-triggered migration and scale-out from main')
parser.add_argument('--worker-instr', action=argparse.BooleanOptionalAction, default=None,
                    help='Enable worker PMU counters required by remote peer load balancing')
args = parser.parse_args()
if not 0 <= args.stop_fail_pct <= 100:
    parser.error('--stop-fail-pct must be between 0 and 100')
if args.replace_sf_dra and not args.setup_sf:
    parser.error('--replace-sf-dra requires --setup-sf')
if not Path(args.sf_dra_kit).is_absolute():
    parser.error('--sf-dra-kit must be an absolute path on the Hosts')
try:
    config = load_config(args.config)
    overrides = {
        'measurement.rates_rps': args.rates,
        'runtime.host_build': args.host_build, 'runtime.dpu_runtime': args.dpu_runtime,
        'runtime.dpa_mux': args.dpa_mux, 'lb.worker_instructions': args.worker_instr,
        'autoscale.enabled': args.autoscale,
    }
    settings = resolve_experiment(config, overrides)
except (ValueError, OSError, yaml.YAMLError) as error:
    parser.error(str(error))
options = plan_options(settings)
network = load_network(Path(__file__).resolve().parent / 'cluster/network.yaml')
hosts = experiment_hosts(config)
pods_per_node = counts_per_node(config)
sf_per_node = counts_per_node(config, sf=True)
if options['dpa_mux'] and options['dpa_mux'] < max(sf_per_node.values()):
    parser.error('--dpa-mux must cover every SF-backed application session on the busiest node')
if args.run:
    validate_orchestrator()
source = Path(__file__).resolve().parent / 'dpumesh'
repo = Path(__file__).resolve().parents[4]
root = args.output.resolve()
root.mkdir(parents=True, exist_ok=True)
assert not (root / 'state.json').exists(), 'Existing execution: inspect before resuming'
assert not (root / 'points').exists(), 'Timed points already exist'
timing_files = ('frontend_timing.patch', 'recommendation_timing.patch', 'recommendation_timing.py')
for path in source.iterdir():
    if path.suffix in {'.py', '.js'} and path.name not in timing_files and not path.name.startswith('test_'):
        shutil.copy2(path, root / path.name)
if settings['statistics']['recommendation_timing']:
    for name in timing_files:
        shutil.copy2(source / name, root / name)
from accounts import ACCOUNTS
(root / 'accounts.json').write_text(json.dumps(ACCOUNTS, indent=2) + '\n')
shutil.copy2(repo / 'measurement/two_node/ob/scripts/overhead/boutique.js', root / 'boutique.js')
# Preserve the validated configuration with the result for later execution.
(root / 'config.yaml').write_text(yaml.safe_dump(config, sort_keys=False))
effective = copy.deepcopy(config)
effective['experiment'] = settings
(root / 'effective-config.yaml').write_text(yaml.safe_dump(effective, sort_keys=False))
(root / 'network.yaml').write_text(yaml.safe_dump(network, sort_keys=False))
plan = dict(app='Online Boutique v0.10.7', namespace=NAMESPACE, run_id=uuid4().hex, hosts=hosts, orchestrator=ORCHESTRATOR,
            sf_setup=dict(enabled=args.setup_sf, kit=args.sf_dra_kit, replace=args.replace_sf_dra),
            network=network,
            control_plane=CONTROL_PLANE, api_endpoint=API_ENDPOINT,
            experiment='intra-node' if len(hosts) == 1 else 'inter-node', loadgen=LOADGEN,
            placement='config.yaml', config=config,
            nodes={name: entry['node'] if 'node' in entry else list(replicas_by_node(entry))
                   for name, entry in config['services'].items()},
            pods=sum(pods_per_node.values()), pods_per_node=pods_per_node,
            sf_per_node=sf_per_node,
            layout={name: sum(replicas_by_node(entry).values()) for name, entry in config['services'].items()},
            workers_per_dpu=15, worker_cpus='1-15', control_cpu=0,
            busy_poll=False, profiling=False, inline_ipsec=True,
            perf_user_access=1, proxy_tracing=False,
            pod_identity='host-sf', dra_driver='function.dpumesh.io',
            repetitions=1, workload='Boutique request mix; continuous load with request-start measurement window',
            stop_fail_pct=args.stop_fail_pct,
            stop_conditions=['HTTP failure threshold', 'both p50>=500ms and p99>=1000ms reached during the sweep',
                             'k6 failure', 'DPU transport or worker lost'],
            baseline='measurement/two_node/ob/raw/load_curve.csv; historical builds/windows differ')
plan.update(options)
(root / 'plan.json').write_text(json.dumps(plan, indent=2) + '\n')
(root / 'expected-runtime-env.json').write_text(json.dumps(runtime_environment(plan), indent=2) + '\n')
env = dict(os.environ, DMESH_OB_REPO=str(repo), DMESH_OB_ACCESS=str(args.access_module.resolve()),
           PYTHONDONTWRITEBYTECODE='1',
           DMESH_OB_CONFIG=str(root / 'config.yaml'),
           DMESH_OB_ACCOUNTS=str(root / 'accounts.json'),
           DMESH_OB_HOST_BUILD=plan['host_build'], DMESH_OB_DPU_RUNTIME=plan['dpu_runtime'])
subprocess.run([sys.executable, '-c', 'from lab import render, POD_COUNT; render(); print(f"Rendered isolated {POD_COUNT}-Pod manifest")'],
               cwd=root, env=env, check=True)
if args.run:
    raise SystemExit(subprocess.call([sys.executable, str(root / 'execute.py')], env=env))
print('Prepared', root, '(no remote actions); add --run to execute')
