# Onelake

This repository is based on https://github.com/duckdb/extension-template, check it out if you want to build and ship your own DuckDB extension.

---

This extension, Onelake, allow you to connect DuckDB to OneLake workspaces and lakehouses, enabling you to query data stored in OneLake directly from DuckDB.

DISCLAIMER: Currently, this extension is in an experimental phase..

## Read modes

`ATTACH` defaults to `READ_MODE 'DIRECT_FILES'`: DuckDB reads the source Parquet
files through the existing Delta/Iceberg-aware reader. It respects table
transaction metadata rather than scanning a raw file glob. Parquet metadata
pruning, footer-based aggregates and DuckDB's file cache can improve performance;
the faster mode still depends on the query and cache state.

**For OneLake row-level security (RLS) or column-level security (CLS), explicitly select
`READ_MODE 'TABLE_API'`.** The extension does not detect security constraints or
automatically switch between modes, including after an access error. Direct-file
reads require the caller's storage permissions and are not a permission bypass;
this reader does not apply RLS/CLS rules locally.

**Compatibility:** the upstream direct-file default is unchanged. Users of earlier
experimental versions of this feature branch that selected Arrow implicitly must
add `READ_MODE 'TABLE_API'`. Mode selection is fixed for an attachment; detach and
reattach to change it.

### Direct Parquet reads (default)

After [loading the extension](#running-the-extension), sign in with `az login`.
Configure OneLake catalog authentication and Azure file authentication for the
same identity:

```sql
LOAD azure;
CREATE SECRET onelake_read (TYPE ONELAKE, PROVIDER credential_chain, CHAIN 'cli');
CREATE SECRET onelake_files (TYPE azure, PROVIDER credential_chain, CHAIN 'cli');

-- Omitted READ_MODE uses direct Parquet reads.
ATTACH '<workspace-id>/<item-id>' AS lake (TYPE ONELAKE, READ_ONLY);
SELECT Price FROM lake.dbo.example LIMIT 10;

-- The explicit equivalent:
ATTACH '<workspace-id>/<item-id>' AS files
    (TYPE ONELAKE, READ_MODE 'DIRECT_FILES', READ_ONLY);
SELECT Price FROM files.dbo.example LIMIT 10;
```

Replace the identifiers, schema, table and `Price` column with your target. Direct-file discovery
supports lakehouse items; it does not enumerate `MirroredDatabase` items.

## Secured reads (preview)

Opt into the OneLake Table API to read caller-authorized Arrow data. It discovers
the selected item's OneLake catalog without falling back to Delta/DFS scans.
With the OneLake secret above, use:

```sql
ATTACH '<workspace-id>/<item-id>' AS secured
    (TYPE ONELAKE, READ_MODE 'TABLE_API', READ_ONLY);
SELECT Price FROM secured.dbo.example LIMIT 10;
```

For this mode, GUIDs avoid requiring Fabric item-list permissions, and the Azure
file secret is not needed. OneLake applies the caller's effective permissions;
an elevated identity may still see unrestricted data.

TABLE_API attachments are read-only; adding secured-mode writes is out of scope.
CREATE, INSERT, UPDATE, DELETE, ALTER and DROP are rejected in this mode. Existing file writes remain
available through DIRECT_FILES attachments (including the default) without
READ_ONLY, subject to their existing limitations, service permissions and
destructive-operation guards. The read-mode examples above use READ_ONLY to block writes.

`READ_CACHE 'PARQUET'` is an experimental, connection-local cache of previously
authorized Arrow results, not the default direct-file reader. **Caching is OFF
by default.** Leave it OFF when each query must obtain fresh service-authorized
data: cached rows can outlive data or security-policy changes. A matching identity
and fresh schema do not prove that row-level permissions are unchanged.

**Permission changes do not automatically refresh or invalidate the cache.**
Previously authorized rows may remain reusable until the TTL expires. If that
is unacceptable, use `READ_CACHE 'OFF'`. Otherwise, choose a low positive
`READ_CACHE_TTL_SECONDS` to reduce the local stale-permission window, not eliminate
it. Fresh reads still depend on the service's own permission-propagation behavior.

```sql
-- No local result reuse (also the default).
ATTACH '<workspace-id>/<item-id>' AS fresh
    (TYPE ONELAKE, READ_MODE 'TABLE_API', READ_CACHE 'OFF', READ_ONLY);

-- Accept stale data and authorization results within an explicit cache window.
ATTACH '<workspace-id>/<item-id>' AS cached
    (TYPE ONELAKE, READ_MODE 'TABLE_API', READ_CACHE 'PARQUET',
     READ_CACHE_TTL_SECONDS 300, READ_ONLY);
```

PARQUET requires TABLE_API and a positive integer `READ_CACHE_TTL_SECONDS`.
This time-to-live (TTL) has no default; 300 seconds is an example. PARQUET requests from earlier
experimental branch versions must now supply a TTL. TTL is measured from the execution read's start, includes filling
the cache, and is never extended by hits. Expiry prevents new hits; already-running
queries may finish. This is not immediate revocation enforcement or secure
deletion. The extension does not call the administrative dataAccessRoles API.
See the [cache instructions](test/README.md#guarded-arrow-to-parquet-cache-experimental)
for private storage requirements and normal cleanup.

Schema binding uses the Delta metadata **Get table** API, not `POST /read`.
DESCRIBE, ordinary EXPLAIN, PREPARE and optimized-away LIMIT 0 queries do not
allocate read sessions or open read streams. An uncached execution allocates a
fresh session with the required columns; a cache hit skips that execution allocation.
Prepared statements do not retain a read session; the current unversioned catalog
still makes DuckDB rebind on EXECUTE, using fresh metadata GETs without a schema cache.
A changed projected name or logical type fails execution rather than silently
converting against stale metadata. Arrow decoding uses the actual execution
stream's physical layout, not a layout inferred from catalog types.
Catalog lookup hands its schema bind to scan binding once within the same
statement; this does not retain schema evidence across executions.

Get table columns support boolean, signed integers, float/double, string, binary,
date, decimal (precision up to 38), `timestamp` (UTC instants/TIMESTAMPTZ) and
`timestamp_ntz` (local TIMESTAMP). Fully described arrays, structs and maps are
supported through Spark `type_json` or `type_text` descriptions. Null type_json
and type_text use type_name and decimal precision/scale. Incomplete, conflicting,
ambiguous or unsupported metadata fails clearly, with **no read or file fallback**.
Metadata GETs still incur service requests; this is not a claim that they are free.
Metadata visibility is not proof of row/column authorization: execution still uses
the secured read API and fails if it cannot provide the requested projection.

Projection is pushed to OneLake; filters, joins, aggregates and LIMIT execute in
DuckDB. COUNT(*) reads authorized rows rather than using catalog row counts,
using a narrow authorized primitive column when available.
Independent streams run concurrently, capped at `min(threads, allocated streams)`
per read allocation. `SET threads=1` retains serial reading; thread settings are
captured when execution opens, including prepared execution. Batches arrive as
ready, so unordered LIMIT samples can change; use ORDER BY when ordering matters.
All streams must finish for a complete result. LIMIT can stop early, but parallel
workers may already have opened additional GETs and prefetched batches.
Each worker holds at most one decoding-in-flight or queued batch, plus its IPC
frame/dictionaries. This memory scales with concurrency and is not constrained
by DuckDB's memory_limit. Native conversion and cache encoding remain serial.
Bind/uncached execution
are separate snapshots; there is no cross-query snapshot guarantee.

The attachment pins the token's tenant/object identity. `CHAIN 'cli'` uses only
Azure CLI; `CHAIN 'env'` rereads the configured token variable; ordered chains
respect the configured order. Acquire Storage tokens for `https://storage.azure.com`
without a trailing slash. CLI/service-principal tokens refresh before new
requests; an in-progress Rust read does not renew tokens or retry after failures.
Switch identities by detaching and reattaching. Reattach after catalog/schema
changes; TABLE_API does not automatically discard entries used by prepared queries.

See [reader test instructions and limits](test/README.md). Live integration checks
authenticated discovery and reads through the Table API, not OneLake's RLS/CLS
enforcement or permission-propagation behavior. Native Iceberg fixtures and
non-Windows builds remain separate qualification work.

For opt-in transfer, decoding and native scan timings, enable
`SET onelake_enable_read_metrics=true` and query `onelake_read_metrics()`.
See [read metrics and benchmark instructions](test/README.md#read-metrics-experimental)
for phase definitions, overlapping timings and measurement limits.

## Features
- Authentication using:
    - Azure service principal credentials (or Fabric Workspace Managed Identity).
    - Credentials from environment variables via a configurable credential chain (`CHAIN 'env'`).
    - Credentials picked up from the Azure CLI logged in user.
- Connect to OneLake workspaces and lakehouses, including multiple lakehouses per workspace.
- Set a default `lakehouse.schema` for queries and auto-discover tables lazily.
- Query both Delta and Iceberg tables stored in OneLake lakehouses with standard SQL (Iceberg remains read-only).
- Delta write operations with the bundled Rust writer in DIRECT_FILES mode (the default, unless READ_ONLY):
    - `INSERT` pipelines with configurable modes (`append`, `overwrite`, `error_if_exists`, `ignore`).
    - Physical `CREATE TABLE` statements that materialize Delta metadata and paths.
    - Guarded `DROP TABLE`, `DELETE`, and `UPDATE` support (no `RETURNING`) with predicate pushdown.
- Session-level tuning knobs for schema evolution, safe casting, target file size, batch size, and destructive-operation opt-in.

### Current Limitations

- Iceberg remains read-only for now; all write paths target Delta tables.
- `DROP TABLE` currently removes the catalog entry only. It does **not** delete the backing folders or `_delta_log` files inside the OneLake lakehouse, even when those directories are empty.
- `DELETE` and `UPDATE` do not support `RETURNING` clauses yet.
- MERGE/UPSERT and ALTER TABLE (add/drop column) are still in development per the roadmap.

### Detailed Documentation
For more detailed documentation on the Onelake extension, including architecture, authentication, database attachment, table discovery, Apache Iceberg support, code reference, API integration, and limitations, please refer to the [DOCUMENTATION.md](DOCUMENTATION.md) file.


## Running the extension

### Local unsigned Windows package

The local experimental package targets **Windows x64 and DuckDB v1.4.2 only**.
Its release label is `OneLakeReadAPI-<short-SHA>`, using the packaged source
commit. Linux/macOS qualification is not implied. Building and checking this
package does not require GitHub Actions or publishing a release.

Extract the archive, verify its SHA-256 checksum, and start an official DuckDB
v1.4.2 Windows x64 executable with `-unsigned`. From the extracted directory:

```sql
LOAD '.\onelake.duckdb_extension';
SELECT extension_name, loaded FROM duckdb_extensions()
WHERE extension_name = 'onelake';
```

Use the authentication and read-mode examples above to connect to an approved
table. No credentials or target IDs are included in the package. The DuckDB
executable is obtained separately; the Microsoft Visual C++ x64 runtime may
also be required. Package metadata records the exact source revision and
validation scope. Unsigned loading is for trusted experimental binaries only.

# Prerequisites
To use the Onelake extension, you need to have access to a OneLake workspace and lakehouse. You will also need to have the necessary credentials for a service principal, azure cli, or an azure storage token & Fabric token (tenant ID, client ID, and client secret) to authenticate with Azure, this extension was tested using a Workspace identity. Please follow the steps documented here : https://learn.microsoft.com/en-us/fabric/security/workspace-identity.

To run the extension code, simply start the shell with `./build/release/duckdb`.

Now we can use the features from the extension directly in DuckDB. For example, to load the extension, run:
Before starting the shell, export the following environment variable to point to your CA certificates file:
```sh
export CURL_CA_PATH=/etc/ssl/certs
# This path may vary based on your operating system and installation but is necessary for successful connections through the delta extension when attempting to validate tokens.

# Optional if using the CLI authentication method
az login

```
Then start the DuckDB shell:
```sh
./build/release/duckdb --unsigned
```
Then, in the DuckDB shell, run:
```sql
LOAD './extension/onelake/onelake.duckdb_extension';
set azure_transport_option_type = 'curl';
CREATE SECRET  (
    TYPE azure,
    PROVIDER service_principal,
    TENANT_ID '<your_tenant_id>',
    CLIENT_ID '<your_client_id>',
    CLIENT_SECRET '<your_client_secret>'
);
-- CREATE SECRET  (
--     TYPE azure,
--     PROVIDER credential_chain,
--     CHAIN 'cli'
-- );

CREATE SECRET onelake (
    TYPE ONELAKE,
    TENANT_ID '<your_tenant_id>',
    CLIENT_ID '<your_client_id>',
    CLIENT_SECRET '<your_client_secret>'
);

-- CREATE SECRET  onelake(
--     TYPE ONELAKE,
--     PROVIDER credential_chain,
--     CHAIN 'cli'
-- );

-- Required format: workspace-name/lakehouse-name.Lakehouse
ATTACH '<your_workspace_name>/<your_lakehouse_name>.Lakehouse'
    AS <your_connection_name>
    (TYPE ONELAKE, READ_MODE 'DIRECT_FILES');

USE <your_connection_name>.<schema_name>;

SHOW TABLES;

SELECT * FROM <your_table_name>;

-- SELECT * FROM <your_iceberg_table_name> USING ICEBERG;

-- Append to a Delta table that lives in the current schema
INSERT INTO people VALUES (1, 'Mark'), (2, 'Hannes');
-- Or insert the results of another query
INSERT INTO fact_sales
SELECT * FROM staging_sales;
```

Optionally, you can replace the secret creation and authentication steps by setting the following environment variables before starting the DuckDB shell:

```sh
export ONELAKE_TENANT_ID='<your_tenant_id>'
export ONELAKE_CLIENT_ID='<your_client_id>'
export ONELAKE_CLIENT_SECRET='<your_client_secret>'
export AZURE_STORAGE_TOKEN='<preissued_onelake_access_token>'
export FABRIC_API_TOKEN='<preissued_fabric_api_token>'
```
And then in the DuckDB shell, you can replace the `CREATE SECRET` statements with:
```sql
CREATE SECRET onelake (
    TYPE ONELAKE,
    TENANT_ID getenv('ONELAKE_TENANT_ID'),
    CLIENT_ID getenv('ONELAKE_CLIENT_ID'),
    CLIENT_SECRET getenv('ONELAKE_CLIENT_SECRET')
);
CREATE SECRET  (
    TYPE azure,
    PROVIDER service_principal,
    TENANT_ID getenv('ONELAKE_TENANT_ID'),
    CLIENT_ID getenv('ONELAKE_CLIENT_ID'),
    CLIENT_SECRET getenv('ONELAKE_CLIENT_SECRET')
);

-- Optional: use preissued tokens stored in env variables (defaults shown)
SET onelake_env_fabric_token_variable = 'FABRIC_API_TOKEN';
SET onelake_env_storage_token_variable = 'AZURE_STORAGE_TOKEN';
CREATE SECRET onelake_env (
    TYPE ONELAKE,
    PROVIDER credential_chain,
    CHAIN 'env'
);
-- Combine chain steps if you want CLI fallback
CREATE SECRET onelake_env_chain (
    TYPE ONELAKE,
    PROVIDER credential_chain,
    CHAIN 'cli, env'
);

-- Optionally keep the token in-session instead of touching the shell
SET VARIABLE AZURE_STORAGE_TOKEN = '<preissued_onelake_access_token>';
```

Every `ATTACH ... (TYPE ONELAKE)` run now tries to auto-create the secrets it needs from those tokens:

- a temporary OneLake secret named `__onelake_env_secret` whose credential chain is `env` for Fabric API calls, and
- an Azure access-token secret named `env_secret` so `httpfs`/`delta` can authenticate against the DFS endpoint.

Both secrets reuse the variable names captured when you issued `CREATE SECRET`, so you only need to provide
`FABRIC_API_TOKEN`/`AZURE_STORAGE_TOKEN` (or their overrides) via environment variables or `SET VARIABLE`. If either
token is missing, `ATTACH` raises an error that points to the exact variable to populate, which avoids ambiguous
"no secret found" failures. Manual Azure secret creation is no longer required in the env-token flow. Token lookup
prefers values from `SET VARIABLE <name>` before falling back to the surrounding environment, which keeps tokens
scoped to the DuckDB session when desired.

The `onelake_env_fabric_token_variable` and `onelake_env_storage_token_variable` options are scoped like any other
DuckDB setting. Set them *before* `CREATE SECRET` when you want the extension to remember different variable names.
When left untouched they continue to default to `FABRIC_API_TOKEN` and `AZURE_STORAGE_TOKEN` respectively.

### Runtime inputs for opt-in live tests

Keep actual workspace/item/tenant IDs, local paths, credentials and generated
reports out of tracked files. Supply target settings through environment variables
in the launching process; acquire tokens from the signed-in Azure CLI identity
without printing them or pasting them into scripts or shell history. Any local
configuration file or report should live outside this checkout. The committed
SQL fixtures contain environment-variable references and synthetic offline IDs,
not a configured live target.

For the [restricted public-holidays tests](test/README.md#restricted-public-holidays-fixture),
run the following from the repository root in a dedicated PowerShell process
after signing in with `az login`. Only approve a target that meets the fixture's
documented schema, country restriction and denied-file-access requirements.
Inputs are trusted test configuration: do not include SQL quotes or newlines.

```powershell
$env:ONELAKE_TEST_WORKSPACE = Read-Host 'Approved workspace GUID'
$env:ONELAKE_TEST_ITEM = Read-Host 'Approved item GUID'
$env:ONELAKE_TEST_SCHEMA = Read-Host 'Schema name'
$env:ONELAKE_TEST_TABLE = Read-Host 'Table name'
$env:ONELAKE_TEST_COUNTRY = Read-Host 'Only country this caller should see'
$env:ONELAKE_LIVE_RESTRICTED_READ_APPROVED = 'true'
$env:UNITTEST_ROOT_DIRECTORY = '.'

try {
    $env:AZURE_STORAGE_TOKEN = az account get-access-token `
        --resource 'https://storage.azure.com' --query accessToken -o tsv
    if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($env:AZURE_STORAGE_TOKEN)) {
        throw 'Storage token acquisition failed'
    }
    $env:FABRIC_API_TOKEN = az account get-access-token `
        --resource 'https://api.fabric.microsoft.com/' --query accessToken -o tsv
    if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($env:FABRIC_API_TOKEN)) {
        throw 'Fabric token acquisition failed'
    }
    & .\build\release\test\unittest.exe `
        'test/sql/onelake_restricted_read_live.test,test/sql/onelake_restricted_cache_live.test'
    if ($LASTEXITCODE -ne 0) { throw 'Restricted live tests failed' }
}
finally {
    Remove-Item Env:AZURE_STORAGE_TOKEN, Env:FABRIC_API_TOKEN -ErrorAction SilentlyContinue
    Remove-Item Env:ONELAKE_LIVE_RESTRICTED_READ_APPROVED -ErrorAction SilentlyContinue
}
```

These tests use `CHAIN 'env'` and do not persist secrets or modify remote data or
policies. Azure CLI may return an unexpired cached token; acquisition does not
force new issuance. Environment variables are process configuration, not an
encrypted secret store; use a trusted host and do not enable credential tracing.

Pass benchmark paths at runtime with `test/benchmark_reads.py --shell <duckdb-path>
--output <new-report-path-outside-checkout>` alongside its required target and
approval arguments. For disk-backed cache tests, supply a new fixture path to
`test/cache/run.ps1 -TempDirectory <new-private-directory-outside-checkout>`.
The restricted TTL fixture instead uses memory-only caching, with no disk path.
See [test instructions](test/README.md) for the complete commands and prerequisites.

### Writing to OneLake tables

`INSERT` now streams chunks into the Delta writer that ships with this repository. A few tips:

- **Target format**: writes are currently limited to Delta tables that already exist in the lakehouse. Iceberg writes
    remain read-only for now.
- **Schema alignment**: DuckDB reuses the table schema discovered during `ATTACH`, so column order and types must match.
    Use an explicit column list (`INSERT INTO people(id, name) VALUES ...`) when you need to reorder or omit columns.
- **Authentication**: the same secrets created for reading are reused for writes. No extra configuration is required
    beyond ensuring the service principal (or issued token) has write permissions in the lakehouse.
- **Row count**: the DuckDB shell shows a single-row result with the number of appended rows (e.g., `2`). If you are
    running in a non-interactive context, capture the result set to read the inserted row count.

Any insertable DuckDB query works, including `INSERT INTO table SELECT ...` pipelines and parameterized statements. The
extension batches the input into Arrow streams and hands them to the Rust-based Delta writer, so large inserts benefit
from DuckDB's vectorized execution without additional configuration.

#### Feature cookbook (all supported writes)

- **Create Delta tables with partitions and properties**

```sql
CREATE TABLE lakehouse.sales (
    order_id BIGINT,
    region VARCHAR,
    sale_date DATE,
    amount DECIMAL(18,2)
) PARTITION BY (region, sale_date)
);
```

The extension automatically rewrites `PARTITION BY (...)` into the appropriate
`onelake_partition_columns` session setting, so legacy workflows using
`SET onelake_partition_columns = 'region,sale_date';` continue to work as well.

- **Append or overwrite data with configurable modes**

```sql
SET onelake_insert_mode = 'overwrite';
SET onelake_schema_mode = 'merge'; -- optional schema evolution

INSERT INTO lakehouse.sales (order_id, region, sale_date, amount)
SELECT order_id, region, sale_date, amount FROM staging.sales_delta;
```

- **Update rows (requires destructive-operation opt-in)**

```sql
SET onelake_allow_destructive_operations = true;

UPDATE lakehouse.sales
SET amount = amount * 1.05
WHERE region = 'NA' AND sale_date = DATE '2025-11-15';
```

- **Delete rows by predicate**

```sql
SET onelake_allow_destructive_operations = true;

DELETE FROM lakehouse.sales
WHERE sale_date < DATE '2025-01-01';
```

- **Drop Delta tables safely**

```sql
SET onelake_allow_destructive_operations = true;
DROP TABLE IF EXISTS lakehouse.sales_archived;
```

Each example mirrors the currently supported feature set (CREATE, INSERT, UPDATE, DELETE, DROP). Refer to the write
settings below to fine-tune performance or safety per session.

#### Write configuration & safety switches

- `SET onelake_insert_mode = 'append|overwrite|error_if_exists|ignore'`
- `SET onelake_schema_mode = 'merge|overwrite'` to control schema evolution when writing.
- `SET onelake_safe_cast = true` to allow widening casts during INSERT.
- `SET onelake_target_file_size = <bytes>` and `SET onelake_write_batch_size = <rows>` for performance tuning.
- `SET onelake_allow_destructive_operations = true` must be issued before running `DROP TABLE`, `DELETE`, or `UPDATE`.
    The setting defaults to `false` so destructive operations are opt-in per session.

## Building
### Managing dependencies
DuckDB extensions uses VCPKG for dependency management. Enabling VCPKG is very simple: follow the [installation instructions](https://vcpkg.io/en/getting-started) or just run the following:
```shell
git clone https://github.com/Microsoft/vcpkg.git
./vcpkg/bootstrap-vcpkg.sh
export VCPKG_TOOLCHAIN_PATH=`pwd`/vcpkg/scripts/buildsystems/vcpkg.cmake
```
Note: VCPKG is only required for extensions that want to rely on it for dependency management. If you want to develop an extension without dependencies, or want to do your own dependency management, just skip this step. Note that the example extension uses VCPKG to build with a dependency for instructive purposes, so when skipping this step the build may not work without removing the dependency.

### Build steps
Now to build the extension, run:
```sh
make
```
The main binaries that will be built are:
```sh
./build/release/duckdb
./build/release/test/unittest
./build/release/extension/onelake/onelake.duckdb_extension
```
- `duckdb` is the binary for the duckdb shell with the extension code automatically loaded.
- `unittest` is the test runner of duckdb. Again, the extension is already linked into the binary.
- `onelake.duckdb_extension` is the loadable binary as it would be distributed.

#### Platform-specific notes

- **macOS cross-compilation**: the Rust-based Delta writer now follows the architecture requested through `CMAKE_OSX_ARCHITECTURES`. If you are building Intel artifacts from an Apple Silicon host, pass `-DCMAKE_OSX_ARCHITECTURES=x86_64` (or `arm64` for native builds) when configuring DuckDB. The build invokes `rustup target add <triple>` automatically, so `rustup` must be available on the PATH.
- **macOS deployment target**: Cargo inherits `MACOSX_DEPLOYMENT_TARGET`, so the build injects a default of `11.0` whenever `CMAKE_OSX_DEPLOYMENT_TARGET` is unset. Override it via `-DCMAKE_OSX_DEPLOYMENT_TARGET=12.3` (for example) if you need a newer baseline to match your distribution policy.
- **Windows builds**: the same Rust target detection produces a `.lib` that matches MSVC expectations, so no manual renaming is required. Simply run the standard `make` (or the corresponding CMake/Ninja invocation) inside a Developer Command Prompt.

### Rust delta writer prerequisites

Write support is implemented in a companion Rust crate (`rust/onelake_delta_writer`) that exposes a
static library consumed by the C++ extension. CMake runs `cargo build --release` automatically, so
remote builds keep working as long as the builder image has `cargo` available. For local builds you
must install a Rust toolchain once (the default stable channel is sufficient):

```sh
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$HOME/.cargo/env"
rustup update stable
```

After installing Rust, re-run `make` and the build will place `libonelake_delta_writer.a` plus the
generated C header under `build/release/onelake_delta_writer/`, making the C++ library available.

To iterate on the Rust writer itself (for example before running an end-to-end local build) you can
use the crate's standard workflow:

```sh
cd rust/onelake_delta_writer
SKIP_ONELAKE_HEADER=1 cargo test
```

Setting `SKIP_ONELAKE_HEADER=1` skips header generation during tests, which keeps the inner loop
fast while still exercising the Delta writer logic.