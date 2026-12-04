import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).with_name("generate-two-main-pod-concurrency-graph.py")


class InitialConcurrencyGraphTest(unittest.TestCase):
    def test_graph_uses_supplied_initial_limits(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            pod_a = root / "a.log"
            pod_b = root / "b.log"
            graph = root / "graph.svg"
            line = (
                "timestamp=2026-11-27T00:00:00Z loadMode=success loadSequence=1 "
                "activeAtStart=1 peakActive=1 partition=0\n"
            )
            pod_a.write_text(line)
            pod_b.write_text(line.replace("partition=0", "partition=1"))

            subprocess.run(
                [sys.executable, str(SCRIPT), str(pod_a), str(pod_b), str(graph), "16", "1"],
                check=True,
                capture_output=True,
                text=True,
            )

            svg = graph.read_text()
            self.assertIn("Pod A initial=16; Pod B initial=1", svg)
            self.assertIn("Main worker B - 1 successful handlers, peakActive=1, initial=1", svg)
            self.assertIn("Red dashed line: initial concurrency.", svg)

    def test_rejects_nonpositive_initial_limit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            pod_a = root / "a.log"
            pod_b = root / "b.log"
            pod_a.write_text("")
            pod_b.write_text("")
            result = subprocess.run(
                [sys.executable, str(SCRIPT), str(pod_a), str(pod_b), str(root / "graph.svg"), "16", "0"],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("positive integers", result.stderr)


if __name__ == "__main__":
    unittest.main()
