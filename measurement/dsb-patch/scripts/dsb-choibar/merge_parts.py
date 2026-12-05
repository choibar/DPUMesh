#!/usr/bin/env python3
"""merge_parts.py RES PART[:RATES]...: configurations measured in parts (one run per load range, each at the setting that
range uses, RES/PART/<cfg>/rep1/r<rate>) appear as one configuration RES/<cfg>: each rate directory is a relative
symlink to its part, latency1 comes from the first part that has it, and evidence.json lists every part's
evidence. PART:RATES links only those rates (e.g. amb-wp-mid:500; the part's lower rate ran first as warm-up).
A rate linked from two parts is an error."""
import json, os, sys

res = sys.argv[1].rstrip('/')
keep = {a.split(':')[0]: ({f'r{x}' for x in a.split(':')[1].split(',')} if ':' in a else None) for a in sys.argv[2:]}
parts = list(keep)
cfgs = sorted({c for p in parts for c in os.listdir(f'{res}/{p}') if os.path.isdir(f'{res}/{p}/{c}/rep1')})
for c in cfgs:
    os.makedirs(f'{res}/{c}/rep1', exist_ok=True)
    ev = {'parts': {}}
    for p in parts:
        src = f'{res}/{p}/{c}'
        if not os.path.isdir(f'{src}/rep1'):
            continue
        for r in sorted(os.listdir(f'{src}/rep1')):
            if keep[p] is not None and r not in keep[p]:
                continue
            dst = f'{res}/{c}/rep1/{r}'
            if os.path.lexists(dst):
                if os.path.realpath(dst) != os.path.realpath(f'{src}/rep1/{r}'):
                    sys.exit(f'{c} {r}: in two parts')
                continue
            os.symlink(os.path.relpath(f'{src}/rep1/{r}', f'{res}/{c}/rep1'), dst)
        if os.path.isdir(f'{src}/latency1') and not os.path.lexists(f'{res}/{c}/latency1'):
            os.symlink(os.path.relpath(f'{src}/latency1', f'{res}/{c}'), f'{res}/{c}/latency1')
        if os.path.exists(f'{src}/evidence.json'):
            ev['parts'][p] = json.load(open(f'{src}/evidence.json'))
    ev['failed'] = [f'{p}: {b}' for p, e in ev['parts'].items() for b in e.get('failed', [])]
    ev['evidence'] = {f'{p}: {k}': v for p, e in ev['parts'].items() for k, v in e.get('evidence', {}).items()}
    json.dump(ev, open(f'{res}/{c}/evidence.json', 'w'), indent=1)
    print(c, sorted(os.listdir(f'{res}/{c}/rep1')), 'failed' if ev['failed'] else 'ok')
