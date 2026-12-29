"""breakdown.py <perf script output>: the share of the proxy's cycles per kind of work.

A sample counts for the first function, from the innermost out, that names a kind; a kernel
sample always counts for the kernel."""
import collections
import re
import sys

KINDS = [
    ("mTLS", r"rustls|aws_lc|_?aes_|gcm_|sha256|sha512|linkerd_meshtls|linkerd_tls"),
    ("telemetry", r"prometheus|linkerd_metrics|linkerd_http_metrics|linkerd_http_prom|linkerd_transport_metrics|opentelemetry"),
    ("mesh policy", r"policy|linkerd_router|linkerd_http_route|linkerd_distribute|linkerd_proxy_balance|linkerd_pool|linkerd_retry"),
    ("L7 protocol", r"\bh2::|hyper|\bhttp::|http_body|httparse|linkerd_proxy_http|linkerd_http|linkerd_app_(in|out)bound"),
    ("runtime", r"tokio|\bmio::|tower|linkerd_stack|futures"),
]


def kind_of(frames):
    if frames and re.search(r"\(\[(kernel|[a-z0-9_]+)[\].]", frames[0]):
        return "kernel"
    for frame in frames:
        for kind, pattern in KINDS:
            if re.search(pattern, frame):
                return kind
    return "other"


counts, frames = collections.Counter(), None
for line in open(sys.argv[1], errors="replace"):
    if not line.strip():
        if frames is not None:
            counts[kind_of(frames)] += 1
        frames = None
    elif line[0].isspace():
        frames = (frames or []) + [line]
    else:
        frames = []
total = sum(counts.values())
print(", ".join(f"{kind} {count / total:.0%}" for kind, count in counts.most_common()), f"({total} samples)")
