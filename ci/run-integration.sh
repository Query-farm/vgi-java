#!/usr/bin/env bash
# Copyright 2026 Query Farm LLC - https://query.farm
#
# Run the vgi integration sqllogictest suite against the Java example worker,
# using a prebuilt standalone `haybarn-unittest` and the signed community vgi
# extension (no C++ build from source). See ci/README.md for the approach.
#
# Required environment:
#   VGI_SRC          path to a Query-farm/vgi checkout (contains test/sql/integration)
#   HAYBARN_UNITTEST path to the haybarn-unittest binary
#   VGI_WORKER_BIN   path to the built example worker launcher
#                    (vgi-example-worker/build/install/.../bin/vgi-example-worker)
# Optional:
#   STAGE            scratch dir for the preprocessed test tree (default: mktemp)
#   BLOB_VENDOR=1    the blob-vendor lane (TRANSPORT=http only): start vgi-rpc's
#                    fake blob vendor with the vgi checkout's
#                    test/start_fake_blob_vendor.sh, so the worker externalizes
#                    results, vends upload URLs and keeps large storage values in
#                    the vendor; run the whole suite that way, then
#                    test/sql/external_storage/* (contract:
#                    docs/testing/blob-test-catalog.md). Needs uvx on PATH.
#   S3_BACKEND=1     with BLOB_VENDOR=1: the same lane on the direct S3 backend
#                    (VGI_STORAGE_BACKEND=s3) instead of the vendor. The worker
#                    writes to an S3-compatible store (S3_UPSTREAM=host:port,
#                    S3_BUCKET, S3_ACCESS_KEY, S3_SECRET_KEY; RustFS in CI) through
#                    ci/s3_vendor_shim.py, which forwards S3 verbatim and answers the
#                    fake vendor's /__stats__ and /__admin__ routes, so the
#                    external_storage/*.test files run unchanged. Needs python3
#                    with boto3.
set -euo pipefail

: "${VGI_SRC:?path to a Query-farm/vgi checkout}"
: "${HAYBARN_UNITTEST:?path to the haybarn-unittest binary}"
: "${VGI_WORKER_BIN:?path to the example worker launcher}"

HERE="$(cd "$(dirname "$0")" && pwd)"
STAGE="${STAGE:-$(mktemp -d)}"
STAGE="$(mkdir -p "$STAGE" && cd "$STAGE" && pwd)"   # absolute: --test-dir and the workers need it
INTEGRATION="$VGI_SRC/test/sql/integration"
[ -d "$INTEGRATION" ] || { echo "::error::no test/sql/integration under VGI_SRC=$VGI_SRC"; exit 1; }

# Every unittest invocation gets --test-config with the extension's
# test/configs/no_error_skip.json. Given no config, DuckDB's sqllogictest runner
# turns any error whose text contains "HTTP" or "Unable to connect" into a SKIP
# and exits 0. Over the http transport EVERY worker error contains "HTTP"
# ("VGI HTTP request failed (HTTP 500) ..."), so that lane reported real failures
# -- and a worker that died mid-run -- as skips. The file comes from the same
# vgi checkout the .test files do, so the two cannot drift; a checkout without it
# is too old for this lane, and that is an error rather than a silent fallback to
# the masking default. (An empty "skip_error_messages": [] crashes the runner,
# which is why the file holds one string no error contains.)
TEST_CONFIG="${VGI_TEST_CONFIG:-$VGI_SRC/test/configs/no_error_skip.json}"
[ -f "$TEST_CONFIG" ] || { echo "::error::no sqllogictest config at $TEST_CONFIG (needs Query-farm/vgi >= a597067)"; exit 1; }
TEST_CONFIG="$(cd "$(dirname "$TEST_CONFIG")" && pwd)/$(basename "$TEST_CONFIG")"

# The runner chdirs to its compiled-in DUCKDB_ROOT_DIRECTORY before resolving any
# test path unless given --test-dir. For CI's prebuilt haybarn-unittest that
# directory does not exist, so the `cd "$STAGE"` below happened to be enough; a
# unittest built from a vgi checkout (`make test-http`) instead ran THAT
# checkout's unstaged .test files -- no httpfs/spatial injection, simple_writable
# included -- with __TEST_DIR__ under the checkout, while the http workers (cwd
# $STAGE) wrote COPY output somewhere the runner never looked. Name the stage.
RUNNER_ARGS=(--test-config "$TEST_CONFIG" --test-dir "$STAGE")

# Transport selection (TRANSPORT=launch|http; default launch) — resolved before
# staging because the http lane needs httpfs injected into every test and drops
# a couple of files the prebuilt binary can't serve over http (see below).
TRANSPORT="${TRANSPORT:-launch}"
BLOB_VENDOR="${BLOB_VENDOR:-0}"
if [ "$BLOB_VENDOR" = "1" ] && [ "$TRANSPORT" != "http" ]; then
  echo "::error::BLOB_VENDOR=1 needs TRANSPORT=http (the vendor externalizes HTTP responses)"; exit 1
fi

# Per-transport staging knobs.
#   AWK_HTTP=1   — the http lane: inject `LOAD httpfs` before each worker ATTACH
#                  (the prebuilt haybarn-unittest doesn't statically link httpfs).
#   HTTP_SKIP    — extra files dropped on the http lane only:
#     * projection_pushdown_repro.test — chunk=2 means one POST round-trip per two
#       rows; transport-agnostic and fully covered by the launch lane (upstream's
#       make test_http drops it for the same reason).
AWK_HTTP=0
HTTP_SKIP=()
# RUNNER_LINKS_EXTENSIONS=1: the runner is a unittest built from a vgi checkout
# (`make test-http`), which links vgi/httpfs/json/parquet statically. Stage the
# .test files verbatim and skip the warm step: the INSTALL ... FROM core/community
# statements preprocess-require.awk writes for the prebuilt haybarn-unittest
# cannot resolve for a dev build's version hash (HTTP 404), and with error
# masking off that fails every file instead of quietly skipping it.
RUNNER_LINKS_EXTENSIONS="${RUNNER_LINKS_EXTENSIONS:-0}"
if [ "$TRANSPORT" = "http" ]; then
  AWK_HTTP=1
  HTTP_SKIP=(
    -not -name 'projection_pushdown_repro.test'
    # This test packages VGI_TEST_WORKER as an executable. An http:// URL is
    # deliberately not executable; the launch lane covers the package lifecycle.
    -not -path './database_worker/package.test'
  )
elif [ -n "${VGI_RPC_SHM_SIZE_BYTES:-}" ]; then
  # The package fixture starts independent worker processes outside the shared
  # launcher whose SHM lifecycle this lane exercises. Keep that transport-mixed
  # lifecycle test in the launch lane; the SHM lane covers the shared worker.
  HTTP_SKIP=(-not -path './database_worker/package.test')
fi

echo "Staging preprocessed tests into $STAGE (transport=$TRANSPORT) ..."
mkdir -p "$STAGE/test/sql/integration"
( cd "$INTEGRATION"
  # writable/simple_writable are out of scope (read-only port);
  # nested_type_combinations segfaults the upstream runner (documented in CLAUDE.md);
  # example_decimal_width needs Decimal32/Decimal64 columns, which arrow-java 19.0.0 lacks.
  #
  # bool_in_union.test used to be dropped here too. It no longer needs to be:
  # upstream disables the whole file centrally with `mode skip` (see its header,
  # test/sql/integration/table_in_out/echo/bool_in_union.test), so staging it is
  # a no-op — the runner reports it as an executed case with zero assertions and
  # adds no skip reason, so neither EXPECTED_SKIP_REASONS nor MIN_EXECUTED is
  # affected. Verified 2026-08-21.
  find . -name '*.test' \
       -not -path '*/writable/*' -not -path '*/simple_writable/*' \
       -not -name 'nested_type_combinations.test' \
       -not -name 'example_decimal_width.test' \
       ${HTTP_SKIP[@]+"${HTTP_SKIP[@]}"} | while read -r f; do
    mkdir -p "$STAGE/test/sql/integration/$(dirname "$f")"
    if [ "$RUNNER_LINKS_EXTENSIONS" = "1" ]; then
      cp "$f" "$STAGE/test/sql/integration/$f"
    else
      awk -v http="$AWK_HTTP" -f "$HERE/preprocess-require.awk" "$f" > "$STAGE/test/sql/integration/$f"
    fi
  done )

# The blob-vendor lane also runs test/sql/external_storage/ (staged the same way).
if [ "$BLOB_VENDOR" = "1" ]; then
  EXTERNAL="$VGI_SRC/test/sql/external_storage"
  [ -d "$EXTERNAL" ] || { echo "::error::no test/sql/external_storage under VGI_SRC=$VGI_SRC (needs vgi >= f9e5df3)"; exit 1; }
  mkdir -p "$STAGE/test/sql/external_storage"
  for f in "$EXTERNAL"/*.test; do
    if [ "$RUNNER_LINKS_EXTENSIONS" = "1" ]; then
      cp "$f" "$STAGE/test/sql/external_storage/"
    else
      awk -v http=1 -f "$HERE/preprocess-require.awk" "$f" > "$STAGE/test/sql/external_storage/$(basename "$f")"
    fi
  done
fi

# The database-worker tests package this executable through a path relative to
# the staged unittest working directory. Staging only .test files leaves that
# path unmatched, so preserve the fixture and its executable bit explicitly.
DATABASE_WORKER_FIXTURE="$VGI_SRC/test/support/database_worker_fixture.sh"
if [ ! -f "$DATABASE_WORKER_FIXTURE" ]; then
  echo "::error::pinned VGI suite is missing $DATABASE_WORKER_FIXTURE" >&2
  exit 1
fi
mkdir -p "$STAGE/test/support"
install -m 0755 "$DATABASE_WORKER_FIXTURE" \
  "$STAGE/test/support/database_worker_fixture.sh"

# Transport recap (resolved above, before staging):
#   launch — flock-coordinated AF_UNIX worker pool, amortising JVM cold-start
#            across the run. Set VGI_RPC_SHM_SIZE_BYTES to also exercise the
#            shared-memory side channel (the `shm` lane).
#   http   — boot the worker as an HTTP server and attach over http:// (mirrors
#            vgi's `make test_http`).
export VGI_WORKER_BIN
export VGI_DATABASE_PACKAGE_WORKER="$VGI_WORKER_BIN"
# The example worker implements the five secret-lookup conformance fixtures
# (SecretLookupFixtures; contract: vgi docs/secret_lookup_fixtures.md), so opt
# the secret/secret_lookup_*.test files in. Unset, they skip.
export VGI_SECRET_LOOKUP_FIXTURES=1
# Scratch dir for the native-branch / required-field-filter fixtures. The tests
# COPY their parquet/csv here and the worker's scan branches read the same path
# back, so both sides must name the SAME directory (upstream gates those 6 tests
# behind `require-env VGI_TEST_BRANCH_DIR`; unset, they silently skip).
export VGI_TEST_BRANCH_DIR="${VGI_TEST_BRANCH_DIR:-$(mktemp -d)}"
echo "branch scratch dir: $VGI_TEST_BRANCH_DIR"
# The txfix writable-table / transaction-hook fixture (vgi
# docs/writable_tx_fixtures.md; TxFixWorker, routed by ci/wrappers/vgi-worker-txfix)
# opts the writable_tx/*.test files in on every lane; VGI_WRITABLE_TX_WORKER is set
# per transport below. Its state is shared by the lane's worker processes through
# files in VGI_TXFIX_STATE_DIR, private to this run so concurrent lanes on one host
# never see each other's rows.
export VGI_WRITABLE_TX_FIXTURES=1
export VGI_TXFIX_STATE_DIR="${VGI_TXFIX_STATE_DIR:-$(mktemp -d)}"
echo "txfix state dir: $VGI_TXFIX_STATE_DIR"
# An empty VGI_RPC_SHM_SIZE_BYTES must not reach the C++ client (it would try to
# attach a zero-size segment); only a real value enables the shm side channel.
[ -n "${VGI_RPC_SHM_SIZE_BYTES:-}" ] || unset VGI_RPC_SHM_SIZE_BYTES

# Background worker processes (http servers) are tracked here and killed on exit.
BG_PIDS=()
cleanup() {
  for p in "${BG_PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
  if declare -F stop_fake_blob_vendor >/dev/null; then stop_fake_blob_vendor; fi
  [ -n "${S3_SHIM_PID:-}" ] && kill "$S3_SHIM_PID" 2>/dev/null || true
}
trap cleanup EXIT

# Blob-vendor lane: start the fake vendor BEFORE any worker boots, so every
# worker inherits VGI_BLOB_VENDOR_URL and the tiny thresholds the script exports
# (4 KiB results / storage values, 32 KiB request cap) and modest test data
# takes every externalization path.
if [ "$BLOB_VENDOR" = "1" ] && [ "${S3_BACKEND:-0}" = "1" ]; then
  : "${S3_UPSTREAM:?host:port of the S3-compatible store}" "${S3_BUCKET:?bucket}"
  : "${S3_ACCESS_KEY:?access key}" "${S3_SECRET_KEY:?secret key}"
  shim_log="$(mktemp)"
  python3 "$HERE/s3_vendor_shim.py" 0 "$S3_UPSTREAM" "$S3_BUCKET" "$S3_ACCESS_KEY" "$S3_SECRET_KEY" \
    > "$shim_log" 2>&1 &
  S3_SHIM_PID=$!
  shim_url=""
  for _ in $(seq 1 100); do
    shim_url="$(sed -n 's/^URL://p' "$shim_log" | head -1)"
    [ -n "$shim_url" ] && break
    kill -0 "$S3_SHIM_PID" 2>/dev/null || break
    sleep 0.1
  done
  [ -n "$shim_url" ] || { echo "::error::s3 vendor shim did not start"; cat "$shim_log"; exit 1; }
  echo "s3 vendor shim: $shim_url -> $S3_UPSTREAM bucket $S3_BUCKET"
  # The tests read their counters and faults from VGI_BLOB_VENDOR_URL; the worker
  # takes the explicit backend, so the vendor URL beside it is not a conflict.
  export VGI_BLOB_VENDOR_URL="$shim_url" VGI_STORAGE_BACKEND=s3
  export VGI_STORAGE_S3_BUCKET="$S3_BUCKET" VGI_STORAGE_S3_ENDPOINT="$shim_url"
  export VGI_STORAGE_S3_PREFIX="lane-$(date +%s)-$$/" VGI_STORAGE_S3_REGION=us-east-1
  export VGI_STORAGE_S3_ACCESS_KEY_ID="$S3_ACCESS_KEY" VGI_STORAGE_S3_SECRET_ACCESS_KEY="$S3_SECRET_KEY"
  export VGI_STORAGE_S3_VERIFY=1 VGI_STORAGE_ALLOW_PLAIN_HTTP=1
  # The thresholds test/start_fake_blob_vendor.sh exports for the vendor lane.
  export VGI_RPC_EXTERNALIZE_THRESHOLD_BYTES="${VGI_RPC_EXTERNALIZE_THRESHOLD_BYTES:-4096}"
  export VGI_RPC_MAX_REQUEST_BYTES="${VGI_RPC_MAX_REQUEST_BYTES:-32768}"
  export VGI_RPC_MAX_UPLOAD_BYTES="${VGI_RPC_MAX_UPLOAD_BYTES:-268435456}"
  export VGI_STORAGE_EXTERNALIZE="${VGI_STORAGE_EXTERNALIZE:-1}"
  export VGI_STORAGE_EXTERNALIZE_BYTES="${VGI_STORAGE_EXTERNALIZE_BYTES:-4096}"
  export VGI_TEST_ALLOW_LOOPBACK_EXTERNAL_LOCATIONS=1
  export VGI_TEST_ARGUMENTS_REF_FAULTS="${VGI_TEST_ARGUMENTS_REF_FAULTS:-1}"
elif [ "$BLOB_VENDOR" = "1" ]; then
  # shellcheck source=/dev/null
  source "$VGI_SRC/test/start_fake_blob_vendor.sh"
fi

# boot_http_worker <executable> — start it as an HTTP server on an ephemeral
# port and set BOOTED_PORT to the port it reports (`PORT:<n>`, the same
# readiness contract as vgi-python's vgi-fixture-http). The executable inherits
# $VGI_WORKER_BIN (the catalog wrappers exec it).
#
# Call it directly, never as `$(boot_http_worker ...)`: a command substitution
# runs in a subshell, so the BG_PIDS entry it appends would be lost and cleanup
# would leave the server running after the script exits.
boot_http_worker() {
  local exe="$1" log pid port=""
  shift
  # Any further arguments are NAME=VALUE pairs for this worker's environment only.
  log="$(mktemp)"
  # Start the worker with its cwd set to $STAGE — the directory the unittest runs
  # from — so DuckDB's per-test temp dir (__TEST_DIR__ → duckdb_unittest_tempdir/
  # <pid>) and the worker resolve the SAME relative path. Without this the http
  # worker (a separate process started from the repo root) cannot create the
  # COPY ... TO destination the test hands it as a relative path.
  ( cd "$STAGE" && exec env VGI_WORKER_BIN="$VGI_WORKER_BIN" "$@" "$exe" --http --port 0 ) >"$log" 2>&1 &
  pid=$!
  BG_PIDS+=("$pid")
  for _ in $(seq 1 60); do
    kill -0 "$pid" 2>/dev/null || { echo "::error::http worker '$exe' exited" >&2; cat "$log" >&2; return 1; }
    port="$(sed -n 's/.*PORT:\([0-9]*\).*/\1/p' "$log" | head -1)"
    [ -n "$port" ] && break
    sleep 0.5
  done
  [ -n "$port" ] || { echo "::error::http worker '$exe' never reported a port" >&2; cat "$log" >&2; return 1; }
  BOOTED_PORT="$port"
}

case "$TRANSPORT" in
  launch)
    # The three wrappers route the one binary into the versioned /
    # versioned_tables / attach_options catalogs.
    export VGI_TEST_WORKER="launch:${VGI_WORKER_BIN}"
    export VGI_VERSIONED_WORKER="launch:${HERE}/wrappers/vgi-worker-versioned"
    export VGI_VERSIONED_TABLES_WORKER="launch:${HERE}/wrappers/vgi-worker-versioned-tables"
    export VGI_ATTACH_OPTIONS_WORKER="launch:${HERE}/wrappers/vgi-worker-attach-options"
    # Same worker: it also serves the `attach_options_required` catalog, whose
    # gated ATTACH is asserted separately (upstream split those assertions out of
    # the shared attach_options_echo.test behind this env var).
    export VGI_ATTACH_OPTIONS_REQUIRED_WORKER="$VGI_ATTACH_OPTIONS_WORKER"
    # bad-enum fixture worker: serves the example catalog but advertises an
    # unrecognized null_handling enum for `double`, driving the C++ parser's
    # strict-enum rejection (bad_enum.test). Skipped over HTTP (like
    # bad-protocol), so wired on the launch lane only.
    export VGI_BAD_ENUM_WORKER="launch:${HERE}/wrappers/vgi-worker-bad-enum"
    export VGI_WRITABLE_TX_WORKER="launch:${HERE}/wrappers/vgi-worker-txfix"
    # We are the launcher transport, so opt into the launcher-only tests
    # (launcher/options_smoke.test) — matches vgi's `make test_launcher`.
    export VGI_REQUIRE_LAUNCHER_TRANSPORT=1
    # Serve the versioned_tables + versioned catalogs over HTTP too: the
    # attach/versioned_tables_*_http and attach/versioning_http tests attach an
    # http:// worker regardless of the main transport. versioning_http exercises
    # the sticky-cookie round-trip (vgi_sticky). (bearer_token / gzip_fallback
    # run as a separate step below since they need VGI_TEST_WORKER itself to be a
    # specially-configured http worker.)
    boot_http_worker "${HERE}/wrappers/vgi-worker-versioned-tables"; vth_port="$BOOTED_PORT"
    export VGI_VERSIONED_TABLES_HTTP_WORKER="http://localhost:${vth_port}"
    echo "versioned_tables http worker on ${VGI_VERSIONED_TABLES_HTTP_WORKER}"
    boot_http_worker "${HERE}/wrappers/vgi-worker-versioned"; vh_port="$BOOTED_PORT"
    export VGI_VERSIONED_HTTP_WORKER="http://localhost:${vh_port}"
    echo "versioned http worker on ${VGI_VERSIONED_HTTP_WORKER}"
    ;;
  http)
    # Whole-suite-over-HTTP (mirrors vgi's `make test_http`). Every ATTACH goes
    # over http://, so the staging step injected `LOAD httpfs` into each test
    # (AWK_HTTP=1) and dropped the two files the prebuilt binary can't serve over
    # http (HTTP_SKIP). The example worker plus the versioned / versioned_tables
    # catalogs are each booted as their own http server.
    #
    # NB: VGI_REQUIRE_LAUNCHER_TRANSPORT is deliberately NOT set — the
    # launcher-only tests (launcher/options_smoke.test) must skip on this lane.
    boot_http_worker "$VGI_WORKER_BIN"; port="$BOOTED_PORT"
    echo "example http worker on port $port"
    export VGI_TEST_WORKER="http://localhost:${port}"
    boot_http_worker "${HERE}/wrappers/vgi-worker-versioned-tables"; vth_port="$BOOTED_PORT"
    export VGI_VERSIONED_TABLES_HTTP_WORKER="http://localhost:${vth_port}"
    export VGI_VERSIONED_TABLES_WORKER="http://localhost:${vth_port}"
    echo "versioned_tables http worker on ${VGI_VERSIONED_TABLES_HTTP_WORKER}"
    boot_http_worker "${HERE}/wrappers/vgi-worker-versioned"; vh_port="$BOOTED_PORT"
    export VGI_VERSIONED_HTTP_WORKER="http://localhost:${vh_port}"
    export VGI_VERSIONED_WORKER="http://localhost:${vh_port}"
    echo "versioned http worker on ${VGI_VERSIONED_HTTP_WORKER}"
    # attach_options catalog over http so attach/attach_options_echo.test runs on
    # this lane too — it's a plain per-attach catalog round-trip (the test even
    # has an explicit "Pool / HTTP safety" section), so http serves it fine.
    boot_http_worker "${HERE}/wrappers/vgi-worker-attach-options"; ao_port="$BOOTED_PORT"
    export VGI_ATTACH_OPTIONS_WORKER="http://localhost:${ao_port}"
    export VGI_ATTACH_OPTIONS_REQUIRED_WORKER="$VGI_ATTACH_OPTIONS_WORKER"
    echo "attach_options http worker on ${VGI_ATTACH_OPTIONS_WORKER}"
    boot_http_worker "${HERE}/wrappers/vgi-worker-txfix"; tx_port="$BOOTED_PORT"
    export VGI_WRITABLE_TX_WORKER="http://localhost:${tx_port}"
    echo "txfix http worker on ${VGI_WRITABLE_TX_WORKER}"
    ;;
  *)
    echo "::error::unknown TRANSPORT=$TRANSPORT (expected launch|http)"; exit 1 ;;
esac

# ---------------------------------------------------------------------------
# Skip contract + executed-case floor.
#
# haybarn-unittest exits 0 whether one test skipped or every test did: a failed
# `require` / `require-env` is a SKIP, not an error. So "All tests passed" is not
# evidence anything ran — a dead shared worker, an empty stage, or a mis-wired
# env var all read as green while the suite quietly tested nothing. Two guards
# close that gap (summarize_run, below):
#
#   * every skip reason must be named in EXPECTED_SKIP_REASONS — an unlisted
#     reason (e.g. a whole-suite `require httpfs`) fails the lane;
#   * the count of executed cases must stay above MIN_EXECUTED — the signature
#     of a silent collapse is this number falling off a cliff.
#
# The strings are the exact reasons the runner prints under "Skipped tests for
# the following reasons:". These are fixtures / lanes this port deliberately does
# not stand up; each is a legitimate, load-bearing skip.
EXPECTED_SKIP_REASONS=(
  'require-env VGI_BAD_PROTOCOL_WORKER'          # incompatible-protocol fixture, not wired here
  'require-env VGI_VISIBILITY_WORKER'            # extension-only protocol-3.3 visibility fixture (visfix, vgi test/support)
  'require-env VGI_WRITE_CONTRACT_WORKER'        # extension-only protocol-3.3 write-path fixture (vgi test/support)
  'require-env VGI_RULES_WORKER'                 # vgi-rust multibatch-repro fixture
  'require-env VGI_SCHEMA_RECONCILE_DB'          # schema-reconcile sqlite fixture, not set here
  'require-env VGI_WORKER_SUPPORTS_DYNAMIC_CODE' # dynamic-code registration, not implemented
  'require-env VGI_HTTP_TRANSPORT'               # http-identity tests; this port never sets the flag
  'require-env VGI_HTTP_DISABLE_ZSTD'            # gzip-fallback; skips in the main run, runs in its own step
  'require-env VGI_HTTP_NO_COMPRESSION'          # no-compression fixture server (Python-side)
  'require-env VGI_TEST_BEARER_TOKEN'            # bearer-auth fixture server
  'require-env VGI_TEST_COMPANION_TARGET'        # companion-catalog fixture (Python-side)
  'require-env VGI_TEST_ICEBERG'                 # iceberg fixture, not stood up here
  'require-env VGI_DOCKER_IMAGE'                 # containerised worker lane
  'require-env VGI_DOCKER_TCP_IMAGE'             # containerised worker over TCP
  'require-env VGI_DOCKER_TX_IMAGE'              # containerised txfix worker (newer vgi suites)
  'require-env VGI_GITHUB_NETWORK_TESTS'         # hits github.com; opt-in only
  'require-env VGI_DATABASE_BUN_WORKER'          # Bun package fixture belongs to its SDK lane
  'require-env VGI_DATABASE_PYTHON_WORKER'       # Python package fixture belongs to its SDK lane
  'require-env VGI_DATABASE_RUST_WORKER'         # Rust package fixture belongs to its SDK lane
  'require-env VGI_MALFORMED_BATCH_WORKER'       # hostile malformed-Arrow fixture (vgi test/support only)
  'require-env VGI_FAULT_WORKER'                # Python-only regression fixture (vgi test/support only)
  'require-env VGI_REGRESSION_WORKER'           # Python-only regression fixture (vgi test/support only)
  'require-env VGI_WRITABLE_STATS_WORKER'       # Python-only regression fixture (vgi test/support only)
  'require-env VGI_ROWID_CONSTRAINT_WORKER'      # hostile rowid-constraint fixture (vgi test/support only)
)
# Lane-specific additions — a skip expected on one lane is a red flag on another.
# The launch lane wires the bad-enum / launcher workers, so those tests RUN
# there; over http they gate off (shared server / no launcher).
if [ "$TRANSPORT" = "http" ]; then
  EXPECTED_SKIP_REASONS+=(
    'require-env VGI_BAD_ENUM_WORKER'
    'require-env VGI_REQUIRE_LAUNCHER_TRANSPORT'
  )
fi
# external_storage/fetch_*.test test the extension's own download client against
# vgi's external_location_probe_worker.py, not the worker: they are outside the
# blob_test contract and skip without VGI_EXTERNAL_PROBE_WORKER.
if [ "$BLOB_VENDOR" = "1" ]; then
  EXPECTED_SKIP_REASONS+=('require-env VGI_EXTERNAL_PROBE_WORKER')
fi

# Engine-gated files (vgi Makefile VGI_ENGINE_TEST_VARS). The native runner
# exports each VGI_ENGINE_* var its engine supports (=1, from the artifact
# manifest, via scripts/ci_fetch_native_runner.py): the files written for
# engines WITHOUT the feature then skip with "require-env-not V", and on an
# engine lacking it (e.g. a local haybarn-unittest with the community
# extension, which exports none) the files that need it skip with
# "require-env V 1". Exactly one side of each pair runs, as in the vgi
# Makefiles VGI_ENGINE_EXPECTED_SKIPS, so allow only that sides skip.
for engine_var in VGI_ENGINE_CORRELATED_NAMED_ARGS VGI_ENGINE_DELETE_RETURNING_VIRTUAL_COLUMNS; do
  if [ "${!engine_var:-}" = "1" ]; then
    EXPECTED_SKIP_REASONS+=("require-env-not $engine_var")
  else
    EXPECTED_SKIP_REASONS+=("require-env $engine_var 1")
  fi
done

# Floor on executed cases in the main suite invocation. Deliberately a floor, not
# an equality — the upstream suite grows. Measured 2026-07-24 against
# Query-farm/vgi main: the launch (and shm, which runs TRANSPORT=launch) lane
# executes 271, the http lane 265. The floors sit ~16 below, leaving headroom for
# churn while staying far above the handful a silent collapse would leave.
# Both floors were raised by 5 when the catalog/catalog_contents*.test files
# started running against this worker's contents_* fixture catalogs.
if [ "$TRANSPORT" = "http" ]; then
  MIN_EXECUTED="${MIN_EXECUTED:-253}"
else
  MIN_EXECUTED="${MIN_EXECUTED:-260}"
fi

cd "$STAGE"

if [ "$RUNNER_LINKS_EXTENSIONS" = "1" ]; then
  # spatial is not among the extensions a vgi build links.
  EXPECTED_SKIP_REASONS+=('require spatial')
else
echo "Warming the extension cache (vgi from community, deps from core) ..."
mkdir -p "$STAGE/test"
cat > "$STAGE/test/_warm.test" <<'EOF'
# name: test/_warm.test
# group: [warm]
statement ok
INSTALL vgi FROM community;

statement ok
INSTALL httpfs FROM core;

statement ok
INSTALL json FROM core;

statement ok
INSTALL parquet FROM core;

statement ok
INSTALL spatial FROM core;
EOF
"$HAYBARN_UNITTEST" "${RUNNER_ARGS[@]}" "test/_warm.test" >/dev/null 2>&1 || echo "::warning::extension warm step did not fully succeed"
rm -f "$STAGE/test/_warm.test"
fi

# summarize_run <log> — parse the runner's console report and enforce the skip
# contract + record the executed-case count. Returns non-zero on an unexpected
# skip reason or a runner that matched no tests at all (the empty-stage
# signature); a suite-assertion failure is caught by the exit code (below).
#
#   total    = the N in the last "[i/N] (..%):" progress line (cases staged)
#   skipped  = the sum of the "Skipped tests for the following reasons:" block
#   executed = total - skipped
MAIN_EXECUTED=0
summarize_run() {
  local log="$1" total skipped executed rc=0 reason
  if grep -q 'No test cases matched\|No tests ran' "$log"; then
    echo "::error::the runner matched no test cases — the glob or the staging is wrong" \
         "(an empty stage still exits 0). transport=$TRANSPORT"
    return 1
  fi
  total="$(sed -n 's/^\[[0-9]*\/\([0-9]*\)\].*/\1/p' "$log" | tail -1)"
  [ -n "$total" ] || { echo "::error::could not parse a test-case total out of the report"; return 1; }
  skipped="$(awk '
    /^Skipped tests for the following reasons:/ { in_block = 1; next }
    in_block && /^[[:space:]]*$/               { in_block = 0; next }
    in_block && match($0, /: [0-9]+[[:space:]]*$/) { n += substr($0, RSTART + 2) }
    END { print n + 0 }' "$log")"
  executed=$(( total - skipped ))
  echo "  executed: $executed / $total   skipped: $skipped   (transport=$TRANSPORT)"
  # Every skip reason must be on the allowlist; an unlisted one fails the lane.
  if [ "$skipped" -gt 0 ]; then
    while IFS= read -r reason; do
      [ -n "$reason" ] || continue
      if printf '%s\n' "${EXPECTED_SKIP_REASONS[@]}" | grep -qxF "$reason"; then
        continue
      fi
      echo "::error::unexpected skip reason '$reason'. Either a gate regressed and a" \
           "whole file silently stopped running, or this skip is legitimate — if so add" \
           "it to EXPECTED_SKIP_REASONS in ci/run-integration.sh with the reason why."
      rc=1
    done < <(awk '
      /^Skipped tests for the following reasons:/ { in_block = 1; next }
      in_block && /^[[:space:]]*$/               { in_block = 0; next }
      in_block && match($0, /: [0-9]+[[:space:]]*$/) { print substr($0, 1, RSTART - 1) }' "$log")
  fi
  MAIN_EXECUTED="$executed"
  return "$rc"
}

# run_unittest <glob...> — run one haybarn-unittest invocation, streaming its
# report, then fail on anything its exit code cannot express: an unexpected skip,
# an empty stage, or a fatal-signal report a fork()ed child printed against the
# parent's counters (invisible to the exit code by construction).
run_unittest() {
  local log rc=0
  log="$(mktemp)"
  # `&& rc=0 || rc=${PIPESTATUS[0]}` keeps the suite's own exit code without
  # tripping errexit and without a trailing `|| true` (which, as a new simple
  # command, would overwrite PIPESTATUS with 0 — the accounting must still run
  # when the suite itself failed).
  "$HAYBARN_UNITTEST" "${RUNNER_ARGS[@]}" "$@" 2>&1 | tee "$log" && rc=0 || rc="${PIPESTATUS[0]}"
  if grep -q 'due to a fatal error condition' "$log"; then
    echo "::error::a forked child ran the test harness's signal handler (see the" \
         "'fatal error condition' block above). The parent exited $rc and would" \
         "otherwise have passed. This is invisible to the exit code by construction."
    rc=1
  fi
  summarize_run "$log" || rc=1
  rm -f "$log"
  return "$rc"
}

# Run the whole suite in ONE invocation (as `make test_launcher` does), streaming
# the runner's native sqllogictest report: a `[i/N] (..%): test/...` progress
# line per file and the final `All tests passed (.. N assertions in M test
# cases)` summary. Out-of-scope tests were dropped at staging, so the glob never
# matches them; any failed assertion, unexpected skip, or executed-case collapse
# fails the job. run_unittest returns non-zero on failure → `set -e` aborts.
echo "Running suite (single invocation — native sqllogictest report) ..."
run_unittest "test/sql/integration/*"

# Blob-vendor lane: the external_storage files, one invocation against the same
# long-lived HTTP worker (the runner executes files one at a time, which the
# vendor's lane-wide counters and armed faults need). Every non-fetch file must
# execute: 10 is the size of the blob_test contract's file set (protocol 3.4
# adds upload_integrity.test; the three fetch_* files need a probe worker).
#
# A file that declares `# server-env: NAME=VALUE` in its head (the vgi runner's
# per-file worker environment: a cold object cache, a lowered StateRef inline
# limit, a worker that does not advertise argument references) runs on its own
# worker booted with that environment, never on the shared one.
if [ "$BLOB_VENDOR" = "1" ]; then
  echo "Running test/sql/external_storage/* (blob vendor $VGI_BLOB_VENDOR_URL) ..."
  ( ENV_FILES=()
    ENV_EXCLUDES=()
    cd "$STAGE"
    for f in test/sql/external_storage/*.test; do
      if head -n 40 "$f" | grep -qE '^#[[:space:]]*server-env:'; then
        ENV_FILES+=("$f")
        ENV_EXCLUDES+=("~$f")
      fi
    done
    cd - >/dev/null
    run_unittest "test/sql/external_storage/*" ${ENV_EXCLUDES[@]+"${ENV_EXCLUDES[@]}"}
    executed="$MAIN_EXECUTED"
    for f in ${ENV_FILES[@]+"${ENV_FILES[@]}"}; do
      mapfile -t kvs < <(head -n 40 "$STAGE/$f" | sed -n \
        's/^#[[:space:]]*server-env:[[:space:]]*\([A-Za-z_][A-Za-z0-9_]*=[^[:space:]]*\)[[:space:]]*$/\1/p')
      echo "Running $f on its own worker (${kvs[*]}) ..."
      boot_http_worker "$VGI_WORKER_BIN" "${kvs[@]}"
      VGI_TEST_WORKER="http://localhost:${BOOTED_PORT}" run_unittest "$f"
      executed=$(( executed + MAIN_EXECUTED ))
    done
    if [ "$executed" -lt "${MIN_EXTERNAL_EXECUTED:-10}" ]; then
      echo "::error::only $executed external_storage test cases executed, floor ${MIN_EXTERNAL_EXECUTED:-10}"
      exit 1
    fi )
  stats="$(python3 -c 'import sys, urllib.request; print(urllib.request.urlopen(sys.argv[1], timeout=10).read().decode().strip())' "$VGI_BLOB_VENDOR_URL/__stats__")"
  echo "fake blob vendor counters: $stats"
  # Evidence the lane externalized at all: results and client uploads (both
  # sized puts since upload-URL v2; the unsized upload_urls route is retired)
  # and storage values all reached the vendor.
  python3 - "$stats" <<'PY'
import json, sys
s = json.loads(sys.argv[1])
missing = [k for k in ("puts", "gets", "storage_puts", "storage_gets") if not s.get(k)]
if missing:
    print(f"::error::the blob vendor saw no {', '.join(missing)}: the worker did not externalize")
    sys.exit(1)
PY
fi

# gzip_fallback.test needs VGI_TEST_WORKER itself to be a zstd-disabled HTTP
# worker (it attaches it directly and asserts the gzip codec fallback). That
# conflicts with the main suite's launch: worker, so run it as a dedicated
# single-test invocation against its own worker. Only on the launch lane (shm is
# the same coverage; the http lane is local-only). The subshell keeps the env
# overrides from leaking (a `VAR=v func` prefix persists in bash, unlike
# `VAR=v some_binary`) and isolates the summarize_run accounting — the floor
# below is checked against the MAIN suite, not this single-test run.
if [ "$TRANSPORT" = "launch" ]; then
  echo "Running http/gzip_fallback.test (zstd-disabled http worker) ..."
  VGI_HTTP_DISABLE_ZSTD=1 boot_http_worker "$VGI_WORKER_BIN"; gz_port="$BOOTED_PORT"
  ( export VGI_TEST_WORKER="http://localhost:${gz_port}" VGI_HTTP_DISABLE_ZSTD=1
    run_unittest "test/sql/integration/http/gzip_fallback.test" )
fi

# shm_pool_metadata.test checks function-to-catalog pool ownership, which only
# the SUBPROCESS transport has (the main launch/shm suite uses socket sessions
# instead of this pool), so it gets its own invocation with the bare binary, just
# as gzip_fallback above gets its own http worker. Same subshell isolation:
# MAIN_EXECUTED and the floor below are the main suite's, not this run's.
if [ "$TRANSPORT" = "launch" ]; then
  echo "Running shm_pool_metadata.test (subprocess transport, private worker) ..."
  ( export VGI_TEST_WORKER="$VGI_WORKER_BIN"
    run_unittest "test/sql/integration/table_in_out/shm_pool_metadata.test" )
fi

# Executed-case floor on the main suite — the collapse-detector. Reached only if
# the runs above passed (a failure already aborted via set -e); MAIN_EXECUTED
# holds the main invocation's count (the gzip subshell does not touch it).
if [ "$MAIN_EXECUTED" -lt "$MIN_EXECUTED" ]; then
  echo "::error::only $MAIN_EXECUTED test cases executed on the $TRANSPORT lane," \
       "floor is MIN_EXECUTED=$MIN_EXECUTED. This is the signature of a suite-wide" \
       "silent skip (a failed require is a SKIP, not an error). Do NOT lower the floor" \
       "to make this pass — find what stopped running."
  exit 1
fi
echo "Executed $MAIN_EXECUTED main-suite test cases (floor $MIN_EXECUTED) on the $TRANSPORT lane."
