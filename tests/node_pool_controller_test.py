import tempfile
import unittest
from pathlib import Path
from copy import deepcopy
from controller.dpumesh_controller import (ControllerError, node_pool_records, build_body,
                                          pod_placements, service_targets_body)


class NodePoolContract(unittest.TestCase):
    def topology(self):
        uid="11111111-1111-1111-1111-111111111111"
        service_uid="22222222-2222-2222-2222-222222222222"
        pod={"metadata":{"uid":uid,"namespace":"bench","name":"backend"},"spec":{"nodeName":"b"},"status":{"podIP":"10.1.0.1"}}
        service={"metadata":{"uid":service_uid,"namespace":"bench","name":"server"},"spec":{"clusterIP":"10.96.0.1","ports":[{"port":8080,"targetPort":8080}]}}
        slices={"metadata":{"namespace":"bench","labels":{"kubernetes.io/service-name":"server"},"ownerReferences":[{"kind":"Service","uid":service_uid}]},"addressType":"IPv4","ports":[{"port":8080}],"endpoints":[{"conditions":{"ready":True},"targetRef":{"kind":"Pod","uid":uid},"addresses":["10.1.0.1"],"nodeName":"b"}]}
        return pod,service,slices

    def body(self,pod,service,slices):
        return build_body(1,[],[pod],[service],[slices],[],node_pool=True)

    def test_signed_names_uids_and_legacy_host_feed_projection(self):
        p,s,e=self.topology();body=self.body(p,s,e)
        self.assertIn(",10.1.0.1,backend\n",body)
        self.assertIn("service=bench/server,10.96.0.1:8080,"+s["metadata"]["uid"],body)
        self.assertIn("endpoint=bench/server,"+p["metadata"]["uid"],body)
        self.assertEqual(pod_placements(body),{p["metadata"]["uid"]:"b"})
        projected=service_targets_body(2,body)
        self.assertIn("bench/server=10.96.0.1:8080\n",projected)
        self.assertIn("endpoint=bench/server,10.1.0.1:8080,"+p["metadata"]["uid"],projected)

    def test_unsupported_service_and_slice_ports_never_advertise_a_replica(self):
        p,s,e=self.topology()
        for port in [{"port":8080,"targetPort":9090},{"port":8080,"targetPort":"grpc"},{"port":8080,"protocol":"UDP"}]:
            service=deepcopy(s);service["spec"]["ports"]=[port]
            body=self.body(p,service,e)
            self.assertIn("service=bench/server,",body) # retained as managed, never TCP
            self.assertNotIn("endpoint=",body)
        for mutate in [lambda x:x["ports"][0].update(port=9090),
                       lambda x:x["metadata"]["ownerReferences"][0].update(uid=p["metadata"]["uid"]),
                       lambda x:x["endpoints"][0].update(addresses=["10.1.0.2"]),
                       lambda x:x["endpoints"][0].update(nodeName="a")]:
            endpoint=deepcopy(e);mutate(endpoint)
            self.assertNotIn("endpoint=",self.body(p,s,endpoint))

    def records(self, text, names=("a", "b")):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "pools"
            path.write_text(text)
            return node_pool_records(path, [f"node={n},127.0.0.1:4790,{'11'*32}" for n in names])

    def test_idle_peers_and_explicit_reverse_name_direction(self):
        self.assertEqual(self.records("b,a,1,7\n"), ["node_pool=b,a,1,7"])
        self.assertEqual(node_pool_records(None, []), [])

    def test_missing_duplicate_unknown_self_and_noncanonical_numbers(self):
        for text in ("", "a,b,1,1\nb,a,1,1\n", "a,c,1,1\n", "a,a,1,1\n",
                     "a,b,0,1\n", "a,b,17,1\n", "a,b,01,1\n", "a,b,1,0\n",
                     "a,b,1,18446744073709551616\n"):
            with self.subTest(text=text), self.assertRaises(ControllerError):
                self.records(text)

    def test_required_nodes_do_not_shrink_with_missing_workloads(self):
        with self.assertRaises(ControllerError):
            self.records("a,b,1,1\n", ("a", "b", "c"))
        self.assertEqual(len(self.records("a,b,1,1\na,c,1,1\nb,c,1,1\n", ("a", "b", "c"))), 3)


if __name__ == "__main__":
    unittest.main()
