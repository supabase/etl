# Snowflake

Run the [Snowflake example](../../../etl-examples/README.md#snowflake)
with the credentials described below.

## Partial updates and materialization

### Querying current state

Query `<physical_table>_CURRENT` for current rows. The raw table contains
CDC history, including partial updates. Taking the latest event alone can
turn omitted values into nulls. See [materialization requirements and diagnostics](https://supabase.github.io/etl/reference/destinations/#partial-updates-and-materialization).

### View permissions and lifecycle

Grant `CREATE VIEW` to ETL and `SELECT` on the public view to readers.
Keep ETL's views and comments intact. Review [view lifecycle and grants](https://supabase.github.io/etl/reference/destinations/#companion-view-permissions-and-lifecycle)
before upgrading, renaming, or resynchronizing a table.

## Request Packing and Large Rows

Snowpipe Streaming accepts up to 4 MiB per compressed request. The encoder
packs rows in order. Rows up to 256 KiB serialized share a zstd frame.
Larger rows each get a separate level-3 frame, so adjacent large rows
cannot share compression history.

The 32 MiB zstd window limits history. Even larger rows can fit if they
compress well. Each active large-row compressor needs about 33.5 MiB of
workspace with zstd 1.5.7, plus the input row and output buffers.

Check `etl_snowflake_row_frames_total` by `outcome` (`fit` or `rejected`).
A single frame exceeding 4 MiB returns `UnsupportedValueInDestination`.
Use the [offline encoder benchmark](../../../etl-benchmarks/README.md#snowflake-encoder-micro-benchmark)
to compare request fill across workloads.

## Running Integration Tests

Start [local Postgres](../../../../DEVELOPMENT.md#start-here) and run
`cargo --locked x test-snowflake`. The command includes integration tests
when `TESTS_SNOWFLAKE_CONNECTION` is set. Use `--credentials skip` for
offline tests or `--credentials required` to fail on missing credentials.
[Credentialed CI](../../../../.github/workflows/snowflake-tests.yml) runs
separately from ordinary PR checks.

### Connection String

Set `TESTS_SNOWFLAKE_CONNECTION` for tests and examples or
`BENCH_SNOWFLAKE_CONNECTION` for benchmarks. Use the same JSON format in
your environment and GitHub Actions secrets. Keep it out of command arguments.

```json
{
  "account": "myorg-myaccount",
  "user": "ETL_USER",
  "database": "ETL_DEV",
  "schema": "PUBLIC",
  "role": "ETL_TEST_ROLE",
  "private_key_passphrase": null,
  "private_key": "<PEM contents of rsa_key.p8>"
}
```

Include the PEM header and footer and encode line breaks as `\n` in JSON.
Only `role` and `private_key_passphrase` are optional. Choose a user
with a default warehouse. Use a separate database for benchmarks.

### Key-Pair Authentication Setup

Run this from a directory outside the repository. Each run saves a new 3072-bit RSA private key in its own directory and prints the public key as a single line.

```bash
(
  set -e -o pipefail
  umask 077
  key_dir=$(mktemp -d ./snowflake-key.XXXXXXXX)
  key_file="$key_dir/rsa_key.p8"

  openssl genrsa 3072 | openssl pkcs8 -topk8 -nocrypt -out "$key_file"
  printf 'Private key saved to %s\n' "$key_file" >&2
  openssl pkey -in "$key_file" -pubout -outform DER | openssl base64 -A
  printf '\n'
)
```

For a new test user, register the public key in Snowflake:

```sql
alter user ETL_USER set rsa_public_key = 'YOUR_PUBLIC_KEY';
```

The user or selected role needs a default warehouse and privileges on the target database/schema:

```sql
-- Shared role used by Snowflake tests, examples, and benchmarks.
CREATE ROLE IF NOT EXISTS etl_test_role;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE etl_test_role;

-- Test/example target used by TESTS_SNOWFLAKE_CONNECTION.
GRANT USAGE ON DATABASE ETL_DEV TO ROLE etl_test_role;
GRANT USAGE ON SCHEMA ETL_DEV.PUBLIC TO ROLE etl_test_role;
GRANT CREATE TABLE ON SCHEMA ETL_DEV.PUBLIC TO ROLE etl_test_role;
GRANT CREATE VIEW ON SCHEMA ETL_DEV.PUBLIC TO ROLE etl_test_role;
GRANT CREATE STAGE ON SCHEMA ETL_DEV.PUBLIC TO ROLE etl_test_role;
GRANT CREATE PIPE ON SCHEMA ETL_DEV.PUBLIC TO ROLE etl_test_role;

-- Benchmark target used by BENCH_SNOWFLAKE_CONNECTION. Each benchmark run
-- creates and drops its own `<SCHEMA>_ETL_BENCHMARKS_<UUID>` schema in ETL_BENCH.
GRANT USAGE ON DATABASE ETL_BENCH TO ROLE etl_test_role;
GRANT CREATE SCHEMA ON DATABASE ETL_BENCH TO ROLE etl_test_role;
GRANT USAGE ON SCHEMA ETL_BENCH.PUBLIC TO ROLE etl_test_role;
GRANT CREATE TABLE ON SCHEMA ETL_BENCH.PUBLIC TO ROLE etl_test_role;
GRANT CREATE VIEW ON SCHEMA ETL_BENCH.PUBLIC TO ROLE etl_test_role;
GRANT CREATE STAGE ON SCHEMA ETL_BENCH.PUBLIC TO ROLE etl_test_role;
GRANT CREATE PIPE ON SCHEMA ETL_BENCH.PUBLIC TO ROLE etl_test_role;

GRANT ROLE etl_test_role TO USER ETL_USER;
```

### Rotate the test key

Follow the [key rotation procedure](https://supabase.github.io/etl/reference/destinations/#rotate-a-snowflake-key-pair).
Update both local and CI secrets and verify fresh test and benchmark
connections before removing the old key.
