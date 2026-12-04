"""Observe TLS 1.3 ServerHello groups for the network lab's WAL worker sessions."""

import os
import re
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone


def main(compose):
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
    # %r includes the client port, which also appears in the cleartext ServerHello.
    settings = {"ssl_groups": "X25519MLKEM768:X25519", "ssl_prefer_server_ciphers": "off",
                "log_disconnections": "on", "log_line_prefix": "%r %a "}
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
                 "-e", "NETWORK_WAL_TLS=1", "tester", "cargo", "nextest", "run", "--locked",
                 "-p", "etl", "-p", "etl-replicator", "--no-default-features", "--test", "main",
                 "--features", "etl/test-utils,etl/failpoints", "--tool-config-file",
                 "network:/work/etl/scripts/network-tests/nextest.toml", "--run-ignored", "only",
                 "--no-tests", "fail", "--success-output", "immediate", "--failure-output", "immediate",
                 "-E", "test(=hostname_connections::ipv6_pipeline_and_dns_change)"],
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
        sockets = {}
        for line in hellos:
            address, port, group = line.rstrip("\n").split("\t")
            if address in {"fd42:6574:6c::11", "fd42:6574:6c::12"}:
                sockets.setdefault(port, set()).add((address, int(group)))

    # Match the worker's application_name to that exact socket. SQLx stores,
    # setup connections and standalone TLS probes also use this database.
    logs = output(*compose, "logs", "--no-log-prefix", "--since", started, "database")
    # PostgreSQL limits application_name to 63 bytes. ETL preserves the worker
    # suffix when truncating its base to accommodate a long pipeline identifier.
    workers = re.findall(r"\((\d+)\) \S+:(apply|table_sync):\S+ LOG:\s+disconnection:", logs)
    observed = set()
    for port, role in workers:
        candidates = sockets.get(port, set())
        if len(candidates) != 1:
            raise RuntimeError(f"Expected one ServerHello group for {role} on port {port}: {candidates}")
        (address, group), = candidates
        observed.add((address, role, group))

    # TLS Supported Groups registry values for X25519MLKEM768 and X25519.
    expected = {("fd42:6574:6c::11", "table_sync", 4588), ("fd42:6574:6c::11", "apply", 4588),
                ("fd42:6574:6c::12", "apply", 29)}
    if observed != expected:
        raise RuntimeError(f"Expected {sorted(expected)}, observed {sorted(observed)}")
    for address, role, group in sorted(observed):
        print(f"WAL {role} on {address} negotiated {'X25519' if group == 29 else 'X25519MLKEM768'}")


if __name__ == "__main__":
    main(sys.argv[1:])
