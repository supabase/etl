#!/usr/bin/env bash
set -euo pipefail

case "$1" in
  etl) package=etl-replicator; test_target=sqlx_tls; test_name=checkpoint_round_trip ;;
  api) package=etl-api; test_target=main; test_name=sqlx_tls::tenant_round_trip ;;
  *) exit 1 ;;
esac

# Resolve the same package and destination features as the release images.
feature_sets=("")
if [[ $package == etl-replicator ]]; then feature_sets+=(egress); fi
for features in "${feature_sets[@]}"; do
  sqlx=$(cargo tree --locked -p "$package" --features "$features" --target aarch64-unknown-linux-gnu \
    -e normal,no-proc-macro --invert sqlx-core --depth 0 --format '{f}')
  if [[ ,$sqlx, != *,_tls-rustls-aws-lc-rs,* || $sqlx == *_tls-rustls-ring* ]]; then
    echo "$package (features=$features) resolved unexpected sqlx-core TLS features: $sqlx" >&2
    exit 1
  fi
done

# IANA Supported Groups values in the final TLS 1.3 ServerHello.
case "$NETWORK_TLS_GROUP" in
  X25519MLKEM768|X25519MLKEM768:X25519) group_id=4588 ;;
  X25519) group_id=29 ;;
  *) echo "Unexpected TLS group: $NETWORK_TLS_GROUP" >&2; exit 1 ;;
esac
capture_dir=$(mktemp -d)
capture=$capture_dir/handshakes.pcapng
dumpcap -p -i eth0 -f "host $NETWORK_TLS_PIN and tcp port 5432" -w "$capture" \
  2>"$capture_dir/dumpcap.log" &
observer=$!
cleanup() {
  if [[ -n $observer ]]; then
    kill -INT "$observer" 2>/dev/null || true
    wait "$observer" || true
  fi
  rm -f "$capture" "$capture_dir/dumpcap.log"
  rmdir "$capture_dir"
}
trap cleanup EXIT
for ((i = 0; i < 50; i++)); do
  grep -q '^File:' "$capture_dir/dumpcap.log" && break
  kill -0 "$observer" || break
  sleep 0.1
done
if ! grep -q '^File:' "$capture_dir/dumpcap.log"; then
  cat "$capture_dir/dumpcap.log" >&2
  exit 1
fi

# Destination SDKs do not participate in these database operations. The release
# graph check above covers feature unification with all of them enabled.
policies=(compatibility)
if [[ $package == etl-replicator ]]; then policies+=(strict); fi
for policy in "${policies[@]}"; do
  ETL_POSTGRES_TLS_POLICY=$policy cargo nextest run --locked -p "$package" --no-default-features --test "$test_target" \
    --tool-config-file network:/work/etl/scripts/network-tests/nextest.toml \
    --run-ignored only --no-tests fail --success-output immediate --failure-output immediate \
    -E "test(=$test_name)"
done

# HelloRetryRequest contains a requested group but no key exchange bytes.
server_groups() {
  tshark -n -r "$capture" \
    -Y 'tls.handshake.type == 2 && tls.handshake.extensions_key_share_key_exchange_length' \
    -T fields -e tls.handshake.extensions_key_share_group
}

# Both operations finish with a pinned wrong-host probe. Wait for its final
# ServerHello so a buffered tail cannot hide a different group or a retry.
saw_final_probe() {
  tshark -n -r "$capture" \
    -Y 'tls.handshake.type == 1 || (tls.handshake.type == 2 && tls.handshake.extensions_key_share_key_exchange_length)' \
    -T fields -e tcp.stream -e tls.handshake.type -e tls.handshake.extensions_server_name |
    awk -F '\t' '$2 == 1 && $3 == "wrong.test" { probe[$1] = 1 }
                 $2 == 2 && probe[$1] { found = 1 }
                 END { exit !found }'
}

for ((i = 0; i < 30; i++)); do
  saw_final_probe 2>/dev/null && break
  kill -0 "$observer" || break
  sleep 0.1
done
kill -INT "$observer"
wait "$observer"
observer=
if ! saw_final_probe; then
  echo "Incomplete TLS capture: missing final ServerHello for wrong.test" >&2
  exit 1
fi
groups=$(server_groups)
selected=$(sort -u <<< "$groups")
if [[ $selected != "$group_id" ]]; then
  echo "Expected ServerHello group $group_id, observed: ${selected:-none}" >&2
  exit 1
fi
if [[ $NETWORK_TLS_GROUP == *:* ]]; then
  # TLS 1.3 identifies every HelloRetryRequest by this ServerHello.random (RFC 8446 §4.1.3).
  retry_random=cf:21:ad:74:e5:9a:61:11:be:1d:8c:02:1e:65:b8:91:c2:a2:11:16:7a:bb:8c:5e:07:9e:09:e2:c8:a8:33:9c
  retries=$(tshark -n -r "$capture" -Y "tls.handshake.type == 2 && tls.handshake.random == $retry_random" \
    -T fields -e frame.number)
  if [[ -n $retries ]]; then
    echo "$package received a HelloRetryRequest with both groups enabled" >&2
    exit 1
  fi
fi
echo "$package: $(wc -l <<< "$groups") ServerHello messages selected group $group_id (ssl_groups=$NETWORK_TLS_GROUP)"
