"""Run the continuous boutique workload and summarize its measurement window."""
from concurrent.futures import ThreadPoolExecutor
import csv
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from accounts import K6
from experiment_config import measurement_options
from k6_interval_stats import classify_counters, read_samples, update_summary, write_intervals


def publish_json(path, value):
    # The controller polls for existence; never expose a partially written file.
    temporary = path.with_name(path.name + '.tmp')
    temporary.write_text(json.dumps(value))
    os.replace(temporary, path)


def load_environment(cfg, root):
    timing = measurement_options(cfg)
    return dict(os.environ, TARGET=cfg['target'], RATE=str(cfg['rate']),
                WARM_S=str(timing['warmup_s']), MEASURE_S=str(timing['measurement_s']),
                PROF_S='0', OB_CONTINUOUS_LOAD='1', OUT=str(root / (cfg['tag'] + '.k6.json')))


def main(config_path):
    root = Path(__file__).resolve().parent
    cfg = json.loads(Path(config_path).read_text())
    tag = cfg['tag']
    timing = measurement_options(cfg)
    interval_ms = timing['stats_interval_ms']
    env = load_environment(cfg, root)
    start_ms = None
    read_fd, write_fd = os.pipe()
    # k6 attributes dropped iterations to the whole scenario. Stream their
    # timestamps even with the interval report disabled. No raw CSV is written.
    cmd = ['taskset', '-c', '0-35', K6, 'run', '--quiet', '--log-format', 'raw',
           '--out', f'csv=fileName=/proc/self/fd/{write_fd},timeFormat=unix_milli',
           str(root / 'workload.js')]
    with ThreadPoolExecutor(max_workers=1) as reader_pool, \
            os.fdopen(read_fd, newline='') as reader, os.fdopen(write_fd, 'wb') as writer:
        started = time.time()
        with subprocess.Popen(cmd, env=env, cwd=root, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True, pass_fds=(write_fd,)) as proc:
            try:
                writer.close()
                samples = reader_pool.submit(read_samples, reader)
                with (root / (tag + '.log')).open('w') as stream:
                    for line in proc.stdout:
                        stream.write(line)
                        stream.flush()
                        found = re.search(r'DMESH_K6_START\s+(\d+)', line)
                        if found:
                            start_ms = int(found[1])
                            publish_json(root / (tag + '.phase.json'), dict(
                                scenario_started_at=start_ms / 1000, observed_at=time.time(),
                                process_start=started, pid=proc.pid, command=cmd))
                status = proc.wait()
            except BaseException:
                proc.terminate()
                raise
        done = dict(status=status, process_start=started, finished_at=time.time(), command=cmd)
        try:
            if start_ms is None:
                raise ValueError('k6 scenario-start marker missing')
            rows = list(classify_counters(samples.result(), start_ms,
                                         timing['warmup_s'], timing['measurement_s']))
            if not status:
                raw_path = Path(env['OUT'])
                summary = json.loads(raw_path.read_text())
                update_summary(summary, rows, timing['measurement_s'])
                publish_json(raw_path, summary)
        except (OSError, ValueError, IndexError, csv.Error) as error:
            done['measurement_error'] = str(error)
        else:
            if interval_ms:
                try:
                    with (root / (tag + '.interval-stats.csv')).open('w', newline='') as stream:
                        write_intervals(stream, rows, start_ms, timing['warmup_s'],
                                        timing['measurement_s'], interval_ms)
                except (OSError, csv.Error) as error:
                    done['interval_stats_error'] = str(error)
    publish_json(root / (tag + '.done.json'), done)
    return status or int('measurement_error' in done)


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1]))
