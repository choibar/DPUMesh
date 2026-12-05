#!/usr/bin/env python3
"""pprof_sum.py PROFILE.pb.gz [PATTERN ...]: a Go pprof profile (CPU, mutex, block) read without the Go toolchain (the
profile is gzipped protobuf with its function names inside: profile.proto's Profile, Sample, Location, Line, Function and
string table). Prints the sample types, the total of the last value type (CPU: ns of CPU; mutex/block: ns of delay) and
its rate over the profile's duration (cores, or goroutines waiting on average), the top functions by self and by
inclusive value, and for each PATTERN the inclusive share of the stacks that contain a function matching it."""
import collections, gzip, re, sys


def varint(b, i):
    x = s = 0
    while True:
        c = b[i]; i += 1
        x |= (c & 0x7f) << s; s += 7
        if c < 0x80:
            return x, i


def fields(b):
    """(field number, wire type, value) of one protobuf message; value = int for varints, bytes for length-delimited."""
    i = 0
    while i < len(b):
        k, i = varint(b, i)
        f, w = k >> 3, k & 7
        if w == 0:
            v, i = varint(b, i)
        elif w == 2:
            n, i = varint(b, i); v = b[i:i + n]; i += n
        elif w == 1:
            v = int.from_bytes(b[i:i + 8], 'little'); i += 8
        elif w == 5:
            v = int.from_bytes(b[i:i + 4], 'little'); i += 4
        else:
            raise ValueError(f'wire type {w}')
        yield f, w, v


def packed(w, v):
    if w == 0:
        return [v]
    out, i = [], 0
    while i < len(v):
        x, i = varint(v, i); out.append(x)
    return out


def load(path):
    raw = gzip.open(path).read()
    strings, funcs, locs, samples, stypes = [], {}, {}, [], []
    duration = period = 0
    for f, w, v in fields(raw):
        if f == 6:
            strings.append(v.decode('utf-8', 'replace'))
        elif f == 1:
            d = {ff: vv for ff, _, vv in fields(v)}; stypes.append((d.get(1, 0), d.get(2, 0)))
        elif f == 5:
            d = {ff: vv for ff, _, vv in fields(v)}; funcs[d.get(1)] = d.get(2, 0)
        elif f == 4:
            lid, lines = None, []
            for ff, ww, vv in fields(v):
                if ff == 1:
                    lid = vv
                elif ff == 4:
                    ld = {a: c for a, _, c in fields(vv)}; lines.append(ld.get(1, 0))
            locs[lid] = lines
        elif f == 2:
            loc, val = [], []
            for ff, ww, vv in fields(v):
                if ff == 1:
                    loc += packed(ww, vv)
                elif ff == 2:
                    val += packed(ww, vv)
            samples.append((loc, val))
        elif f == 10:
            duration = v
    name = lambda fid: strings[funcs.get(fid, 0)] if funcs.get(fid, 0) < len(strings) else '?'
    types = [(strings[t], strings[u]) for t, u in stypes]
    stacks = []
    for loc, val in samples:
        st = []
        for l in loc:              # leaf first; within a location the inlined callees come first
            st += [name(fid) for fid in locs.get(l, [])]
        stacks.append((st, val[-1] if val else 0))
    return types, stacks, duration


def main():
    path, pats = sys.argv[1], sys.argv[2:]
    types, stacks, dur = load(path)
    tot = sum(v for _, v in stacks)
    sec = dur / 1e9 if dur else None
    print(f'{path}: types {types}; total {tot / 1e9:.3f} s' + (f' over {sec:.1f} s = {tot / 1e9 / sec:.2f}' if sec else ''))
    if not tot:
        return
    self_, incl = collections.Counter(), collections.Counter()
    for st, v in stacks:
        if st:
            self_[st[0]] += v
        for fn in set(st):
            incl[fn] += v
    short = lambda s: re.sub(r'^github\.com/cilium/cilium/', '', s)[:95]
    print('  self:      ' + '; '.join(f'{short(f)} {v / tot:.0%}' for f, v in self_.most_common(8)))
    print('  inclusive: ' + '; '.join(f'{short(f)} {v / tot:.0%}' for f, v in incl.most_common(14) if not f.startswith('runtime.goexit')))
    for p in pats:
        v = sum(val for st, val in stacks if any(re.search(p, fn) for fn in st))
        print(f'  [{p}] {v / tot:.1%}' + (f' = {v / 1e9 / sec:.2f}' if sec else ''))


main()
