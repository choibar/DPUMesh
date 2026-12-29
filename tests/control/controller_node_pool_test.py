import tempfile
import unittest
from copy import deepcopy
from pathlib import Path

from control.controller.dpumesh_controller import (
    ControllerError,
    build_body,
    node_pool_records,
    pod_placements,
    service_targets_body,
    validate_call_graph,
)


class NodePoolContract(unittest.TestCase):
    def topology(self):
        uid = "11111111-1111-1111-1111-111111111111"
        service_uid = "22222222-2222-2222-2222-222222222222"
        pod = {
            "metadata": {"uid": uid, "namespace": "bench", "name": "backend"},
            "spec": {"nodeName": "b"},
            "status": {"podIP": "10.1.0.1"},
        }
        service = {
            "metadata": {"uid": service_uid, "namespace": "bench", "name": "server"},
            "spec": {"clusterIP": "10.96.0.1", "ports": [{"port": 8080, "targetPort": 8080}]},
        }
        endpoint_slice = {
            "metadata": {
                "namespace": "bench",
                "labels": {"kubernetes.io/service-name": "server"},
                "ownerReferences": [{"kind": "Service", "uid": service_uid}],
            },
            "addressType": "IPv4",
            "ports": [{"port": 8080}],
            "endpoints": [
                {
                    "conditions": {"ready": True},
                    "targetRef": {"kind": "Pod", "uid": uid},
                    "addresses": ["10.1.0.1"],
                    "nodeName": "b",
                }
            ],
        }
        return pod, service, endpoint_slice

    def body(self, pod, service, endpoint_slice):
        return build_body(1, [], [pod], [service], [endpoint_slice], [], node_pool=True)

    def test_pod_names_service_uids_and_service_targets_projection(self):
        pod, service, endpoint_slice = self.topology()
        body = self.body(pod, service, endpoint_slice)
        self.assertIn(",10.1.0.1,backend\n", body)
        self.assertIn("service=bench/server,10.96.0.1:8080," + service["metadata"]["uid"], body)
        self.assertIn("endpoint=bench/server," + pod["metadata"]["uid"], body)
        self.assertEqual(pod_placements(body), {pod["metadata"]["uid"]: "b"})
        projected = service_targets_body(2, body)
        self.assertIn("bench/server=10.96.0.1:8080\n", projected)
        self.assertIn("endpoint=bench/server,10.1.0.1:8080," + pod["metadata"]["uid"], projected)

    def test_dra_binding_preserves_node_pool_service_validation(self):
        pod, service, endpoint_slice = self.topology()
        pod["metadata"]["labels"] = {"app": "server"}
        service["spec"]["selector"] = {"app": "server"}
        claim = {
            "status": {
                "allocation": {
                    "devices": {
                        "results": [
                            {"driver": "function.dpumesh.io", "pool": "b", "device": "sf-305"}
                        ]
                    }
                },
                "reservedFor": [{"resource": "pods", "uid": pod["metadata"]["uid"]}],
            }
        }
        body = build_body(
            1, [], [pod], [service], [endpoint_slice], [], node_pool=True, claims=[claim]
        )
        binding = "function=b,305," + pod["metadata"]["uid"] + ",backend,server\n"
        self.assertIn(binding, body)
        self.assertIn("endpoint=bench/server," + pod["metadata"]["uid"], body)
        service["spec"]["ports"][0]["targetPort"] = 9090
        body = build_body(
            2, [], [pod], [service], [endpoint_slice], [], node_pool=True, claims=[claim]
        )
        self.assertIn(binding, body)
        self.assertNotIn("endpoint=", body)

    def test_unsupported_service_and_slice_ports_never_advertise_a_replica(self):
        pod, service, endpoint_slice = self.topology()
        for port in [
            {"port": 8080, "targetPort": 9090},
            {"port": 8080, "targetPort": "grpc"},
            {"port": 8080, "protocol": "UDP"},
        ]:
            changed = deepcopy(service)
            changed["spec"]["ports"] = [port]
            body = self.body(pod, changed, endpoint_slice)
            self.assertIn("service=bench/server,", body)  # retained as managed, never TCP
            self.assertNotIn("endpoint=", body)
        for mutate in [
            lambda x: x["ports"][0].update(port=9090),
            lambda x: x["metadata"]["ownerReferences"][0].update(uid=pod["metadata"]["uid"]),
            lambda x: x["endpoints"][0].update(addresses=["10.1.0.2"]),
            lambda x: x["endpoints"][0].update(nodeName="a"),
        ]:
            changed = deepcopy(endpoint_slice)
            mutate(changed)
            self.assertNotIn("endpoint=", self.body(pod, service, changed))

    def records(self, text, names=("a", "b")):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "pools"
            path.write_text(text)
            return node_pool_records(path, [f"node={n},127.0.0.1:4790,{'11'*32}" for n in names])

    def test_idle_peers_and_explicit_reverse_name_direction(self):
        self.assertEqual(self.records("b,a,1,7\n"), ["node_pool=b,a,1,7"])
        self.assertEqual(node_pool_records(None, []), [])

    def test_bidirectional_pool_admits_both_replica_directions(self):
        directions = self.records("a,b,15,7,bidirectional\n")
        self.assertEqual(directions, ["node_pool=a,b,15,7,bidirectional"])
        self.graph("ns/x,ns/y\n", [("x", "a"), ("x", "b"), ("y", "a"), ("y", "b")], directions)

    def test_missing_duplicate_unknown_self_and_noncanonical_numbers(self):
        for text in (
            "",
            "a,b,1,1\nb,a,1,1\n",
            "a,c,1,1\n",
            "a,a,1,1\n",
            "a,b,0,1\n",
            "a,b,17,1\n",
            "a,b,01,1\n",
            "a,b,1,0\n",
            "a,b,1,18446744073709551616\n",
            "a,b,1,1,unknown\n",
            "a,b,1,1,bidirectional\nb,a,1,1\n",
        ):
            with self.subTest(text=text), self.assertRaises(ControllerError):
                self.records(text)

    def test_required_nodes_do_not_shrink_with_missing_workloads(self):
        with self.assertRaises(ControllerError):
            self.records("a,b,1,1\n", ("a", "b", "c"))
        self.assertEqual(len(self.records("a,b,1,1\na,c,1,1\nb,c,1,1\n", ("a", "b", "c"))), 3)

    def test_workers_must_match_every_required_pair(self):
        with self.assertRaises(ControllerError):
            self.records("a,b,16,1\na,c,8,1\nb,c,16,1\n", ("a", "b", "c"))

    def graph(self, rows, placements, directions=("node_pool=a,b,16,1",)):
        services = [
            {"metadata": {"namespace": "ns", "name": name}, "spec": {"selector": {"app": name}}}
            for name in ("x", "y", "z")
        ]
        pods = [
            {
                "metadata": {"namespace": "ns", "labels": {"app": app}},
                "spec": {"nodeName": node},
                "status": {"conditions": []},
            }
            for app, node in placements
        ]
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "graph"
            path.write_text(rows)
            validate_call_graph(path, list(directions), pods, services)

    def test_dag_alone_does_not_imply_node_pair_direction(self):
        self.graph("ns/x,ns/y\nns/y,ns/z\n", [("x", "a"), ("y", "b"), ("z", "b")])
        with self.assertRaisesRegex(ControllerError, "direction violation"):
            self.graph("ns/x,ns/y\nns/y,ns/z\n", [("x", "a"), ("y", "b"), ("z", "a")])

    def test_unready_failover_and_rolling_replicas_are_checked(self):
        # The reverse-node caller/server replicas have no Ready status. They
        # still belong to the declared edge's placement cross product.
        with self.assertRaisesRegex(ControllerError, "direction violation"):
            self.graph("ns/x,ns/y\n", [("x", "a"), ("x", "b"), ("y", "a"), ("y", "b")])
        self.graph(
            "ns/x,ns/y\n",
            [("x", "a"), ("y", "b"), ("y", "c")],
            ("node_pool=a,b,16,1", "node_pool=a,c,16,1", "node_pool=b,c,16,1"),
        )

    def test_graph_input_is_required_for_multi_worker_and_checked(self):
        validate_call_graph(None, ["node_pool=a,b,1,1"], [], [])
        validate_call_graph(None, ["node_pool=a,b,16,1,bidirectional"], [], [])
        with self.assertRaises(ControllerError):
            validate_call_graph(None, ["node_pool=a,b,16,1"], [], [])
        for rows in ("ns/x,ns/y\nns/x,ns/y\n", "ns/x\n"):
            with self.subTest(rows=rows), self.assertRaises(ControllerError):
                self.graph(rows, [])
        self.graph("ns/x,ns/y\n", [])  # No Pods: transport can still prewarm.
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "graph"
            path.write_text("ns/x,ns/y\n")
            validate_call_graph(path, ["node_pool=a,b,16,1"], [], [])  # No Services yet.
            selectorless = {"metadata": {"namespace": "ns", "name": "x"}, "spec": {}}
            with self.assertRaisesRegex(ControllerError, "requires a Service selector"):
                validate_call_graph(path, ["node_pool=a,b,16,1"], [], [selectorless])


if __name__ == "__main__":
    unittest.main()
