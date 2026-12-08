"""Disable Host SMT/turbo and fix all online CPUs at 2.3 GHz.

Run as root with `apply` before deployment and `check` around each point.
Settings remain applied after the experiment; no boot configuration is changed.
"""
import json
import pathlib
import sys

ROOT = pathlib.Path('/sys/devices/system/cpu')
TARGET_KHZ = 2300000


def read(path):
    return path.read_text().strip()


def write(path, value):
    path.write_text(str(value) + '\n')


def expand(value):
    cpus = set()
    for part in value.split(','):
        first, _, last = part.partition('-')
        cpus.update(range(int(first), int(last or first) + 1))
    return cpus


def snapshot():
    online = read(ROOT / 'online')
    active = expand(online)
    siblings = {str(cpu): sorted(expand(read(ROOT / f'cpu{cpu}/topology/thread_siblings_list')) & active)
                for cpu in sorted(active)}
    knobs = {}
    for pattern in ('intel_pstate/no_turbo', 'cpu[0-9]*/cpufreq/base_frequency',
                    'cpu[0-9]*/cpufreq/scaling_governor',
                    'cpu[0-9]*/cpufreq/scaling_min_freq', 'cpu[0-9]*/cpufreq/scaling_max_freq'):
        for path in ROOT.glob(pattern):
            cpu_name = path.relative_to(ROOT).parts[0]
            if cpu_name.startswith('cpu') and cpu_name[3:].isdigit() and int(cpu_name[3:]) not in active:
                continue
            if path.exists():
                knobs[str(path.relative_to(ROOT))] = read(path)
    return dict(control=read(ROOT / 'smt/control'), active=read(ROOT / 'smt/active'),
                online=online, online_siblings=siblings, knobs=knobs)


def frequency_targets():
    targets = {}
    for cpu in sorted(expand(read(ROOT / 'online'))):
        policy = ROOT / f'cpu{cpu}/cpufreq'
        if 'performance' not in read(policy / 'scaling_available_governors').split():
            raise ValueError(f'{policy}: performance governor unavailable')
        for name in ('scaling_min_freq', 'scaling_max_freq'):
            int(read(policy / name))
        targets[policy] = TARGET_KHZ
    if not targets:
        raise ValueError('No online CPU frequency policies')
    return targets


def configure(mode):
    assert mode in ('apply', 'check')
    before = snapshot()
    targets = frequency_targets()  # Validate every online CPU before writing.
    turbo = ROOT / 'intel_pstate/no_turbo'
    if read(turbo) not in ('0', '1'):
        raise ValueError('Unsupported Intel turbo control')
    if mode == 'apply':
        if before['control'] == 'on':
            write(ROOT / 'smt/control', 'off')
        write(turbo, 1)
        online = expand(read(ROOT / 'online'))
        for policy, target in targets.items():
            if int(policy.parent.name[3:]) not in online:
                continue
            write(policy / 'scaling_governor', 'performance')
            # Preserve min <= max while moving from either side of the target.
            write(policy / 'scaling_min_freq', min(target, int(read(policy / 'scaling_min_freq'))))
            write(policy / 'scaling_max_freq', target)
            write(policy / 'scaling_min_freq', target)
    after = snapshot()
    assert after['control'] in ('off', 'forceoff', 'notsupported'), after
    assert after['active'] == '0', after
    assert all(len(siblings) == 1 for siblings in after['online_siblings'].values()), after
    assert read(turbo) == '1', 'Turbo must be disabled'
    for policy, target in frequency_targets().items():
        assert read(policy / 'scaling_governor') == 'performance', policy
        assert int(read(policy / 'scaling_min_freq')) == target, policy
        assert int(read(policy / 'scaling_max_freq')) == target, policy
    return dict(mode=mode, before=before, after=after)


if __name__ == '__main__':
    print(json.dumps(configure(sys.argv[1]), indent=2))
