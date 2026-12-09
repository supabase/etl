"""Regression tests for the WAL network lab's handshake observer."""

import unittest

from wal_tls import worker_groups


class WorkerGroupsTest(unittest.TestCase):
    def test_client_port_reused_across_server_addresses(self):
        hellos = [
            "fd42:6574:6c::11\t51000\t4588\n",
            "fd42:6574:6c::12\t51000\t29\n",
        ]
        logs = (
            "fd42:6574:6c::11 fd42:6574:6c::30(51000) etl:table_sync:1:42 LOG:  disconnection:\n"
            "fd42:6574:6c::12 fd42:6574:6c::30(51000) etl:apply:1 LOG:  disconnection:\n"
        )

        self.assertEqual(worker_groups(hellos, logs), {
            ("fd42:6574:6c::11", "table_sync", 4588),
            ("fd42:6574:6c::12", "apply", 29),
        })
