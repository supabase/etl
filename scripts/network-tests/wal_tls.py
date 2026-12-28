"""Observe TLS 1.3 ServerHello groups for the network lab's WAL worker sessions."""

import os
import re
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone


def worker_groups(hellos, logs):
    """Match worker disconnects to ServerHellos by server address and client port."""
    groups_by_socket = {}
    for line in hellos:
        address, port, group = line.rstrip("\n").split("\t")
        groups_by_socket.setdefault((address, port), set()).add(int(group))

    # %L identifies the server endpoint. The same client port can connect to both.
    # ETL preserves the worker suffix even when it truncates the application name.
    workers = re.findall(
        r"^(\S+) \S+\((\d+)\) \S+:(apply|table_sync):\S+ LOG:\s+disconnection:",
        logs, re.MULTILINE,
    )
    observed = set()
    for address, port, role in workers:
        groups = groups_by_socket.get((address, port), set())
        if len(groups) != 1:
            raise RuntimeError(
                f"Expected one ServerHello group for {role} on {address}, client port {port}: {groups}"
            )
        (group,) = groups
        observed.add((address, role, group))
    return observed


def main(compose, policy):
    tester = [*compose, "exec", "-T", "tester"]
    admin = [*compose, "exec", "-T", "-u", "postgres", "database",
             "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-d", "postgres"]

    def output(*args):
        return subprocess.check_output(args, text=True).strip()

    def configure(statements):
        for statement in statements:
            output(*admin, "-c", statement)
        output(*admin, "-c", "select pg_reload_conf()")

    started = datetime.now(timezone.utc).isoformat()
    settings = {"ssl_groups": "X25519MLKEM768:X25519", "ssl_prefer_server_ciphers": "off",
                "log_disconnections": "on", "log_line_prefix": "%L %r %a "}
    with tempfile.TemporaryFile(mode="w+") as hellos:
        observer = None
        try:
            configure([f"alter system set {key} = '{value}'" for key, value in settings.items()])
            for _ in range(50):
                if output(*admin, "-c", "show ssl_groups") == settings["ssl_groups"]:
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("PostgreSQL did not load the hybrid group list")

            # Emit only the selected group and the socket. A HelloRetryRequest
            # has no key exchange bytes and cannot satisfy this display filter.
            observer = subprocess.Popen(
                [*tester, "sh", "-c",
                 '"$@" & pid=$!; read -r stop; kill -INT "$pid"; wait "$pid"', "observe",
                 "tshark", "-n", "-p", "-l", "-i", "eth0", "-f", "tcp port 5432",
                 "-Y", "tls.handshake.type == 2 && tls.handshake.extensions_key_share_key_exchange_length",
                 "-T", "fields", "-e", "ipv6.src", "-e", "tcp.dstport",
                 "-e", "tls.handshake.extensions_key_share_group"],
                stdin=subprocess.PIPE, stdout=hellos, text=True,
            )
            # Observe a verified admin handshake before allowing any worker to
            # start. TShark's startup message precedes the capture becoming ready.
            for _ in range(20):
                subprocess.run([*tester, "openssl", "s_client", "-brief", "-starttls", "postgres",
                                "-connect", "admin.test:5432", "-CAfile", "/certs/root.crt",
                                "-verify_hostname", "admin.test", "-verify_return_error"],
                               stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL, check=True, timeout=5)
                time.sleep(0.1)
                if os.pread(hellos.fileno(), 4096, 0):
                    break
            else:
                raise RuntimeError("The TLS observer did not record the admin handshake")

            subprocess.run(
                [*compose, "exec", "-T", "-w", "/work/etl", "-e", "CARGO_TARGET_DIR=/targets/etl",
                 "-e", "NETWORK_WAL_TLS=1", "-e", f"ETL_POSTGRES_TLS_POLICY={policy}",
                 "tester", "cargo", "nextest", "run", "--locked",
                 "-p", "etl", "-p", "etl-replicator", "--no-default-features", "--test", "network",
                 "--features", "etl/test-utils,etl/failpoints", "--tool-config-file",
                 "network:/work/etl/scripts/network-tests/nextest.toml", "--run-ignored", "only",
                 "--no-tests", "fail", "--success-output", "immediate", "--failure-output", "immediate",
                 "-E", "test(=hostname_connections::ipv6_pipeline_reconnects_after_dns_change)"],
                check=True,
            )
        finally:
            try:
                if observer is not None:
                    observer.communicate(input="stop\n", timeout=15)
                    if observer.returncode:
                        raise RuntimeError(f"TShark exited with status {observer.returncode}")
            finally:
                configure([f"alter system reset {key}" for key in settings])

        hellos.seek(0)
        logs = output(*compose, "logs", "--no-log-prefix", "--since", started, "database")
        observed = worker_groups(hellos, logs)

    # TLS Supported Groups registry values for X25519MLKEM768 and X25519.
    reconnect_group = 4588 if policy == "strict" else 29
    expected = {("fd42:6574:6c::11", "table_sync", 4588), ("fd42:6574:6c::11", "apply", 4588),
                ("fd42:6574:6c::12", "apply", reconnect_group)}
    if observed != expected:
        raise RuntimeError(f"Expected {sorted(expected)}, observed {sorted(observed)}")
    for address, role, group in sorted(observed):
        print(f"WAL {policy} {role} on {address} negotiated {'X25519' if group == 29 else 'X25519MLKEM768'}")


if __name__ == "__main__":
    for policy in ("compatibility", "strict"):
        main(sys.argv[1:], policy)
