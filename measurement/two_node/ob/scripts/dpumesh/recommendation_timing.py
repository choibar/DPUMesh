"""Sample the server dispatch and execution stages of ListRecommendations."""
from concurrent.futures import ThreadPoolExecutor
from contextvars import Context, ContextVar
import csv
from dataclasses import dataclass
from functools import wraps
from io import StringIO
import os
import time

import grpc


METADATA_KEY = 'x-dpumesh-ob-recommendation-start'
METHOD = '/hipstershop.RecommendationService/ListRecommendations'
OUTPUT = '/tmp/dpumesh-ob-recommendation-timing.csv'
COLUMNS = (
    'handler_end_unix_ns', 'handler_ns', 'list_products_ns',
    'frontend_start_unix_ns', 'host_dispatch_unix_ns',
    'frontend_to_host_dispatch_ns', 'host_dispatch_to_executor_submit_ns',
    'executor_queue_ns', 'executor_start_to_handler_ns',
    'frontend_node', 'server_node',
)


@dataclass(slots=True)
class Sample:
    frontend_node: str
    frontend_start_unix_ns: int
    host_dispatch_unix_ns: int
    dispatch_ns: int
    submit_ns: int = 0
    executor_start_ns: int = 0
    handler_start_ns: int | None = None
    handler_end_unix_ns: int | None = None
    handler_ns: int | None = None
    list_products_ns: int | None = None


current_sample = ContextVar('ob_recommendation_sample', default=None)


def time_handler(handler):
    @wraps(handler)
    def timed(*args, **kwargs):
        sample = current_sample.get()
        if sample is None:
            return handler(*args, **kwargs)
        sample.handler_start_ns = time.perf_counter_ns()
        try:
            return handler(*args, **kwargs)
        finally:
            sample.handler_ns = time.perf_counter_ns() - sample.handler_start_ns
            sample.handler_end_unix_ns = time.time_ns()
    return timed


class TimingInterceptor(grpc.ServerInterceptor):
    def intercept_service(self, continuation, details):
        if details.method == METHOD:
            for key, value in details.invocation_metadata or ():
                if key != METADATA_KEY:
                    continue
                # grpcio has delivered the request metadata to its Python
                # dispatcher. It receives the unary message in the executor.
                dispatch_ns = time.perf_counter_ns()
                dispatch_unix_ns = time.time_ns()
                node, _, start = value.partition(':')
                try:
                    start_ns = int(start)
                except ValueError:
                    break
                if node and start_ns > 0:
                    current_sample.set(Sample(node, start_ns, dispatch_unix_ns, dispatch_ns))
                break
        return continuation(details)


class TimingExecutor(ThreadPoolExecutor):
    def __init__(self, max_workers, logger):
        super().__init__(max_workers=max_workers)
        self.logger = logger
        self.node = os.environ.get('OB_RECOMMENDATION_TIMING_NODE', '')
        self.fd = os.open(OUTPUT, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        if os.fstat(self.fd).st_size == 0:
            os.write(self.fd, (','.join(COLUMNS) + '\n').encode('ascii'))

    def submit(self, fn, /, *args, **kwargs):
        # The patched grpcio 1.80 sync server runs its interceptors in the same
        # per-RPC Context whose bound run() it passes to executor.submit().
        ctx = getattr(fn, '__self__', None)
        sample = ctx.get(current_sample) if isinstance(ctx, Context) else None
        if sample is None:
            return super().submit(fn, *args, **kwargs)
        sample.submit_ns = time.perf_counter_ns()
        return super().submit(self._run_sample, sample, fn, args, kwargs)

    def _run_sample(self, sample, fn, args, kwargs):
        sample.executor_start_ns = time.perf_counter_ns()
        try:
            return fn(*args, **kwargs)
        finally:
            self._write_sample(sample)

    def _write_sample(self, sample):
        fd = self.fd
        if fd is None:
            return
        # Host clocks may have different offsets. Keep both raw timestamps for
        # cross-node runs and report their difference only on the same host.
        before_dispatch = sample.host_dispatch_unix_ns - sample.frontend_start_unix_ns
        row = StringIO()
        csv.writer(row, lineterminator='\n').writerow((
            sample.handler_end_unix_ns, sample.handler_ns, sample.list_products_ns,
            sample.frontend_start_unix_ns, sample.host_dispatch_unix_ns,
            before_dispatch if sample.frontend_node == self.node and before_dispatch >= 0 else None,
            sample.submit_ns - sample.dispatch_ns,
            sample.executor_start_ns - sample.submit_ns,
            sample.handler_start_ns - sample.executor_start_ns if sample.handler_start_ns is not None else None,
            sample.frontend_node, self.node,
        ))
        try:
            # Each worker owns its sample once submit() hands it off. A single
            # append keeps concurrent CSV writes from interleaving.
            os.write(fd, row.getvalue().encode('utf-8'))
        except OSError as error:
            if self.fd is not None:
                # Already running workers can still hold fd until they finish.
                self.fd = None
                self.logger.warning('Disabling recommendation timing: %s', error)
