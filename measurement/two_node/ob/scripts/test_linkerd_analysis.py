"""Check interval metrics rather than reporting cumulative startup counters."""
import unittest
from analyze_linkerd_sweep import metric_delta


class MetricDelta(unittest.TestCase):
    def metrics(self, count, total, below_one, admin):
        label = 'direction="inbound",target_port="8080",tls="true"'
        return '\n'.join([
            f'request_total{{{label}}} {count}',
            f'request_total{{direction="inbound",target_port="4191"}} {admin}',
            f'response_latency_ms_count{{{label}}} {count}',
            f'response_latency_ms_sum{{{label}}} {total}',
            f'response_latency_ms_bucket{{{label},le="1"}} {below_one}',
            f'response_latency_ms_bucket{{{label},le="10"}} {count}',
            f'response_latency_ms_bucket{{{label},le="+Inf"}} {count}',
        ]) + '\n'

    def test_delta_excludes_admin_and_startup(self):
        result = metric_delta(self.metrics(100, 200, 50, 1000), self.metrics(120, 260, 60, 9000), 10)
        value = result['inbound:all']
        self.assertEqual(value['rps'], 2)
        self.assertEqual(value['mean_ms'], 3)
        self.assertEqual(value['tls_fraction'], 1)
        self.assertEqual(value['p50_ms'], 1)
        self.assertAlmostEqual(value['p99_ms'], 9.82)

    def test_counter_reset_is_not_throughput(self):
        with self.assertRaisesRegex(ValueError, 'Counter reset'):
            metric_delta(self.metrics(100, 200, 50, 0), self.metrics(1, 2, 1, 0), 10)


if __name__ == '__main__':
    unittest.main()
