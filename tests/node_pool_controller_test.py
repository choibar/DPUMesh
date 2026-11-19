import tempfile
import unittest
from pathlib import Path
from controller.dpumesh_controller import ControllerError, node_pool_records


class NodePoolContract(unittest.TestCase):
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
