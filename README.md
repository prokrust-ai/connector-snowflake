# Prokrust Snowflake connector

Read native Snowflake tables with the [SQL API](https://docs.snowflake.com/en/developer-guide/sql-api/index).
Browse an approved set of schemas, inspect the result columns and stage
a full table or a column projection as typed Parquet with row lineage.
The connector issues generated read-only queries. Views, external tables,
dynamic tables, hybrid tables, Iceberg tables and custom SQL are unsupported.

## Configure the source

1. Give a dedicated Snowflake service user a restricted reader role.
   Grant usage on the warehouse, database and approved schemas, and
   `SELECT` on the required tables. Restrict other role grants and disable
   secondary roles for this user. Keep the budget and timeout under
   warehouse administrator control. Probes and schema discovery issue queries
   that can resume a suspended warehouse.
2. Choose one credential method below. Use an account hostname such as
   `example-retail.snowflakecomputing.com` without a scheme, port or path.
   Use exact stored names for the database, schema, role, user, warehouse,
   table and columns. Conventional unquoted Snowflake names are uppercase.
   This release supports names starting with a letter or underscore and
   containing up to 255 ASCII letters, digits, underscores or dollar signs.
3. Install the matching CRD and [controller chart](charts/connector-snowflake/README.md).
   Set verified image digests, descriptor digest, workspace RBAC, network
   egress and artifact access. The installer must supply an exact binding
   between each workspace namespace and its non-secret source spec.
   Restrict who can create connections and edit Secrets.
4. Edit and apply the matching connection example. The connection spec is
   immutable. Create a new connection when the scope or Secret name changes.
   Probe before creating a table. Use the [v1 selector](examples/selector.json)
   for `DEMO.RETAIL.INVOICES`. The database is fixed by the connection.

### Kubernetes workload identity

Configure [Snowflake OIDC federation](https://docs.snowflake.com/en/user-guide/workload-identity-federation)
for your cluster's trusted issuer, the exact ServiceAccount subject and an
account-specific audience. For the example the subject is
`system:serviceaccount:analytics:prokrust-connector-runtime-snowflake` and
the audience is `https://example-retail.snowflakecomputing.com`. Set the same
audience in Snowflake's `OIDC_AUDIENCE_LIST`, the chart's
`runtimeSourceTokenAudience` and its `runtimeTokenAudiences` list. Check
that issuer discovery and verification keys are accessible to Snowflake.

Use the [federation overlay](examples/install-federation.yaml) with the
[federated connection](examples/retail-federation.json). The runtime reads
the rotating 15-minute ServiceAccount projection for each request.
Federation forbids a source Secret. Separate workspaces when workloads
must assume different identities.

### Programmatic access token

Issue a [programmatic access token](https://docs.snowflake.com/en/user-guide/programmatic-access-tokens)
restricted to the reader role. Configure expiry and applicable network
policies. Use the [token overlay](examples/install-token.yaml) with the
[token connection](examples/retail-token.json). Supply the following
four keys through a workspace Secret named `snowflake-read`.

| Key | Example or source |
| --- | --- |
| `accountHost` | `example-retail.snowflakecomputing.com` |
| `expectedUser` | `PROKRUST_READER` |
| `role` | `RETAIL_READER` |
| `token` | Token value from your secret manager |

Use a dedicated Secret separate from artifact credentials. The runtime
checks the binding and rereads a single projected generation on each
request. Rotate by updating the same Secret. Neither authentication mode
falls back to another credential. The probe verifies the effective user,
role, database and warehouse.

## Scan semantics and limits

A scan first checks table metadata, then submits one asynchronous SELECT.
The statement determines consistency for that table. Separate scans have
independent snapshots. The signed snapshot descriptor records the handle,
schema, projection, partition layout and first partition digest. A
replacement replica can replay the same statement result, including
partition zero. Each staged partition has a distinct source ID and
zero-based row offsets. A changed or expired result requires replanning.

* Submit retries use the [same request ID and retry flag](https://docs.snowflake.com/en/developer-guide/sql-api/submitting-requests).
  Requests have up to three attempts with jitter. Long retry hints return
  to the caller. Outstanding statements have server timeouts up to 120
  seconds, with best-effort cancellation after polling failures.
* Snapshots expire locally after 20 hours or sooner if Snowflake evicts
  results. Each statement supports up to 1,024 columns, 1,024 partitions
  and 64 KiB of serialized snapshot metadata. Each response is limited to
  16 MiB before and after gzip decompression.
* Request and source byte budgets include metadata reads, polls and
  downloaded payloads. Source rows count staged input rows. The SDK meters
  output bytes. Strict billed-byte budgets are unsupported. Result size
  alone cannot bound warehouse costs.
* The [JSONv2 decoder](https://docs.snowflake.com/en/developer-guide/sql-api/handling-responses)
  handles text, booleans, floating point, fixed point up to 38 digits,
  dates and timestamps. Integers of up to 18 digits use Int64. Larger
  fixed-point values use Decimal128. NTZ timestamps stay local. LTZ and
  TZ timestamps become UTC instants. Sub-microsecond values, unsupported
  types and invalid metadata fail the scan. Project only supported columns.

## Verify

Run `sh scripts/check.sh` for Rust, registry compatibility, Helm, status
reference and admission tests. Tests use a local TLS SQL API fixture.
The optional offline data test checks all four file hashes against the
[UCI Retail manifest](https://github.com/prokrust-ai/datasets/tree/e78434217f72860a6c3c2ba698de0693d5b42c9a/uci-retail/v1),
converts the original rows to SQL API string values, then verifies the
decoded Parquet values and row offsets.

```sh
PROKRUST_UCI_RETAIL=../datasets/uci-retail/v1 \
  cargo test --locked --lib uci_retail_roundtrip -- --ignored --nocapture
```

For live verification, load those fixtures as four native tables in an
isolated test database. Probe both credential modes, browse the schema,
inspect each table and scan the expected 5,852 customers, 4,619 products,
36,594 invoices and 766,079 invoice lines. Compare keys, totals and dates.
For a multi-partition result, rotate the projected credentials and resume
on a second replica. Verify each source row appears once. Keep test
credentials outside the repository and set a warehouse spend limit.

Licensed under Apache-2.0.
