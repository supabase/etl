"""Regression tests for the pinned SQLx probes in the TLS capture."""

import subprocess
import unittest
from pathlib import Path


class SqlxProbeTest(unittest.TestCase):
    def test_one_complete_wrong_host_stream_per_policy(self):
        matcher = Path(__file__).with_name("sqlx-probes.awk")
        first = "0\t1\twrong.test\n0\t2\t\n"
        second = "1\t1\twrong.test\n"
        for policies, capture, expected_status in [
            (1, first, 0),
            (2, first, 1),
            (2, first + second, 1),
            (2, first + second + "0\t2\t\n", 1),
            (2, first + "1\t1\tadmin.test\n1\t2\t\n", 1),
            (2, first + second + "1\t2\t\n", 0),
        ]:
            with self.subTest(policies=policies, capture=capture):
                result = subprocess.run(
                    ["awk", "-v", f"expected={policies}", "-f", matcher],
                    input=capture, text=True,
                )
                self.assertEqual(result.returncode, expected_status)
