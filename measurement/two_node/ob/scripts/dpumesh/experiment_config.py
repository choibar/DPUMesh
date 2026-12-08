"""Offline validation and translation of OB experiment settings.

No node access belongs here. Both preparation and runtime verification use
the same explicit environment, rather than inheriting old experiment knobs.
"""
import copy
import math


DEFAULT_EXPERIMENT = {
    'measurement': {
        'rates_rps': [100, 250, 500] + list(range(1000, 10001, 250)),
        'warmup_s': 5, 'duration_s': 30, 'between_points_s': 2,
        'stats_interval_ms': 0, 'cpu_sample_interval_s': 1,
    },
    'statistics': {'interval_ms': 1000, 'log': False, 'qdelay': False, 'recommendation_timing': False},
    'lb': {
        'enabled': True, 'policy': 'least-instr', 'worker_instructions': False,
        'peer_mapping': 'fixed', 'peer_direction': 'forward', 'p2c_alpha': 0.35,
    },
    'autoscale': {
        'enabled': False, 'saturation_instr_ps': 2_200_000_000, 'overload_pct': 80,
        'overload_periods': 2, 'load_ms': 1000, 'cooldown_ms': 3000,
        'flow_cooldown_ms': 30000, 'steer_ms': 5000,
    },
    'quiet': {
        'interval_s': 2, 'windows': 5, 'timeout_s': 900,
        'preflight_max_cores': .25, 'main_max_cores': .3,
    },
    'runtime': {
        'host_build': '/opt/dpumesh-sf',
        'dpu_runtime': '/opt/dpumesh-sf-runtime', 'dpa_mux': 64,
    },
}


def _merge(target, values, path='experiment'):
    if not isinstance(values, dict):
        raise ValueError(path + ' must be a mapping')
    for key, value in values.items():
        if key not in target:
            raise ValueError(f'Unknown configuration key: {path}.{key}')
        if isinstance(target[key], dict):
            _merge(target[key], value, path + '.' + key)
        else:
            target[key] = copy.deepcopy(value)


def _integer(value, path, low, high=None):
    if type(value) is not int or value < low or (high is not None and value > high):
        limit = f'{low}..{high}' if high is not None else f'>= {low}'
        raise ValueError(f'{path} must be an integer in {limit}')


def _number(value, path, low, inclusive=False):
    try:
        finite = type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        finite = False
    if (not finite
            or (value < low if inclusive else value <= low)):
        raise ValueError(f'{path} must be a finite number {">=" if inclusive else ">"} {low}')


def validate_experiment(values):
    """Resolve missing settings without changing the caller's configuration."""
    result = copy.deepcopy(DEFAULT_EXPERIMENT)
    _merge(result, values)
    for section, keys in {
            'statistics': ('log', 'qdelay', 'recommendation_timing'), 'lb': ('enabled', 'worker_instructions'),
            'autoscale': ('enabled',)}.items():
        for key in keys:
            if type(result[section][key]) is not bool:
                raise ValueError(f'experiment.{section}.{key} must be a boolean')
    m = result['measurement']
    rates = m['rates_rps']
    if (not isinstance(rates, list) or not rates
            or any(type(rate) is not int or rate <= 0 for rate in rates)
            or rates != sorted(set(rates))):
        raise ValueError('experiment.measurement.rates_rps must be strictly increasing positive integers')
    for key in ('warmup_s', 'duration_s'):
        _integer(m[key], 'experiment.measurement.' + key, 1)
    for key in ('between_points_s', 'cpu_sample_interval_s'):
        _number(m[key], 'experiment.measurement.' + key, 0, inclusive=True)
    _integer(m['stats_interval_ms'], 'experiment.measurement.stats_interval_ms', 0)
    _integer(result['statistics']['interval_ms'], 'experiment.statistics.interval_ms', 1, 2**32 - 1)
    if result['lb']['policy'] not in ('least-instr', 'least-flows'):
        raise ValueError('experiment.lb.policy must be least-instr or least-flows')
    lb = result['lb']
    if lb['peer_mapping'] not in ('fixed', 'p2c'):
        raise ValueError('experiment.lb.peer_mapping must be fixed or p2c')
    if lb['peer_direction'] not in ('forward', 'bidirectional'):
        raise ValueError('experiment.lb.peer_direction must be forward or bidirectional')
    if lb['peer_direction'] == 'bidirectional' and lb['peer_mapping'] != 'fixed':
        raise ValueError('experiment.lb.peer_direction bidirectional requires fixed peer_mapping')
    _number(lb['p2c_alpha'], 'experiment.lb.p2c_alpha', 0, inclusive=True)
    if lb['p2c_alpha'] > 1:
        raise ValueError('experiment.lb.p2c_alpha must be <= 1')
    autoscale = result['autoscale']
    _integer(autoscale['saturation_instr_ps'], 'experiment.autoscale.saturation_instr_ps', 100, 2**64 - 1)
    _integer(autoscale['overload_pct'], 'experiment.autoscale.overload_pct', 1, 100)
    for key in ('overload_periods', 'load_ms', 'steer_ms'):
        _integer(autoscale[key], 'experiment.autoscale.' + key, 1, 2**32 - 1)
    for key in ('cooldown_ms', 'flow_cooldown_ms'):
        _integer(autoscale[key], 'experiment.autoscale.' + key, 0, 2**32 - 1)
    q = result['quiet']
    _integer(q['windows'], 'experiment.quiet.windows', 1)
    for key in ('interval_s', 'timeout_s', 'preflight_max_cores', 'main_max_cores'):
        _number(q[key], 'experiment.quiet.' + key, 0)
    if q['timeout_s'] < q['interval_s'] * q['windows']:
        raise ValueError('experiment.quiet.timeout_s must cover interval_s * windows')
    runtime = result['runtime']
    _integer(runtime['dpa_mux'], 'experiment.runtime.dpa_mux', 0, 128)
    for key in ('host_build', 'dpu_runtime'):
        if not isinstance(runtime[key], str) or not runtime[key].startswith('/') or '\x00' in runtime[key]:
            raise ValueError('experiment.runtime.' + key + ' must be an absolute path')
    return result


def resolve_experiment(config, overrides=None):
    result = validate_experiment(config.get('experiment', {}))
    for path, value in (overrides or {}).items():
        if value is not None:
            section, key = path.split('.')
            if section not in result or key not in result[section]:
                raise ValueError('Unknown override: ' + path)
            result[section][key] = copy.deepcopy(value)
    return validate_experiment(result)


def plan_options(settings):
    m, lb = (settings[k] for k in ('measurement', 'lb'))
    return dict(
        experiment_settings=copy.deepcopy(settings), rates=m['rates_rps'],
        warmup_s=m['warmup_s'], measurement_s=m['duration_s'],
        between_points_s=m['between_points_s'], stats_interval_ms=m['stats_interval_ms'],
        cpu_sample_interval_s=m['cpu_sample_interval_s'],
        lb_enabled=lb['enabled'], flow_placement=lb['policy'] if lb['enabled'] else 'round-robin',
        worker_instr=lb['worker_instructions'], flow_stats=True,
        peer_mapping=lb['peer_mapping'], peer_direction=lb['peer_direction'], p2c_alpha=lb['p2c_alpha'],
        flowstat_ms=settings['statistics']['interval_ms'], flowstat_log=settings['statistics']['log'],
        dpa_mux=settings['runtime']['dpa_mux'], host_build=settings['runtime']['host_build'],
        dpu_runtime=settings['runtime']['dpu_runtime'])


def runtime_environment(plan):
    """Translate resolved settings and explicitly disable legacy timers."""
    defaults = plan_options(validate_experiment({}))
    def get(key):
        value = plan.get(key)
        return defaults[key] if value is None else value
    values = {
        'DMESH_FLOW_PLACEMENT': get('flow_placement'), 'DMESH_FLOW_STATS': '1',
        'DMESH_WORKER_INSTR': int(get('worker_instr')),
        'DMESH_FLOWSTAT_MS': get('flowstat_ms'), 'DMESH_FLOWSTAT_LOG': int(get('flowstat_log')),
        'DMESH_DPA_MUX': get('dpa_mux'),
        'DPUMESH_PEER_MAPPING': get('peer_mapping'),
        'DPUMESH_PEER_P2C_ALPHA': get('p2c_alpha'),
        # Keep historical runtime templates from starting the diagnostic timers.
        'DMESH_MIGRATE_PERIOD_MS': 0, 'DMESH_MIGRATE_MAX': 0,
        'DMESH_SCALE_AFTER_MS': 0, 'DMESH_SCALE_IN_AFTER_MS': 0, 'DMESH_SCALE_COUNT': 2,
    }
    settings = plan.get('experiment_settings', {})
    # The proxy enables this probe when the variable exists, even at "0".
    if settings.get('statistics', {}).get('qdelay', False):
        values['DMESH_QDELAY'] = 1
    autoscale = settings.get('autoscale', DEFAULT_EXPERIMENT['autoscale'])
    values.update(
        DMESH_AUTOSCALE=int(autoscale['enabled']),
        DMESH_SATURATION_INSTR_PS=autoscale['saturation_instr_ps'],
        DMESH_OVERLOAD_PCT=autoscale['overload_pct'],
        DMESH_OVERLOAD_PERIODS=autoscale['overload_periods'],
        DMESH_LOAD_MS=autoscale['load_ms'],
        DMESH_AUTOSCALE_COOLDOWN_MS=autoscale['cooldown_ms'],
        DMESH_FLOW_COOLDOWN_MS=autoscale['flow_cooldown_ms'],
        DMESH_MIGRATE_STEER_MS=autoscale['steer_ms'],
        DMESH_MIGRATE_SPARE=int(autoscale['enabled']),
    )
    return {key: str(value) for key, value in values.items()}


def measurement_options(plan):
    defaults = plan_options(validate_experiment({}))
    return {key: plan.get(key, defaults[key]) for key in (
        'warmup_s', 'measurement_s', 'between_points_s', 'stats_interval_ms', 'cpu_sample_interval_s')}


def quiet_options(plan):
    return plan.get('experiment_settings', {}).get('quiet', DEFAULT_EXPERIMENT['quiet']).copy()
