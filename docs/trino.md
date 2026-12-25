# Trino

The [dbdcx](https://github.com/dbdcx/dbdc-extension-sdk) table function `trino(sql, gateway_url, user, catalog, schema, token)`
reads a query through Trino Gateway and returns Arrow batches. Only the first two arguments are required.

```sql
SELECT * FROM trino('SELECT count(*) AS nations FROM tpch.tiny.nation', 'http://127.0.0.1:18083');
```

## Driver arguments

| Argument | Meaning |
| --- | --- |
| `sql` | One Trino query that can appear inside a subquery. Use a read-only identity. |
| `gateway_url` | HTTPS origin with no path, query, credentials or fragment. HTTP is allowed for localhost and loopback IPs. |
| `user` | `X-Trino-User`, defaults to `dbdcx`. |
| `catalog`, `schema` | Optional session defaults, such as `tpch` and `tiny`. |
| `token` | Optional bearer token for HTTPS. Plans, logs, network tools or SQL history can expose it. |

The [manifest](../dbdcx.yaml) declares the function. Pass the token without the `Bearer` prefix.
The driver sends it as `Authorization: Bearer …` on planning, execution and subsequent page requests.
This example uses a placeholder for a short-lived access token.

```sql
SELECT * FROM trino('SELECT current_user', 'https://trino.example.org',
                    'analyst', 'tpch', 'tiny', '<TOKEN>');
```

## Registering the function in Hyper

Mount the compiled component and allow the gateway hostname in the host's HTTP settings.
Use its exact origin in the registration. The local example also requires HTTP on loopback.

```sql
CREATE TEMPORARY FUNCTION trino(
    "sql" text, "gateway_url" text, "user" text DEFAULT NULL,
    "catalog" text DEFAULT NULL, "schema" text DEFAULT NULL, "token" text DEFAULT NULL
) RETURNS TABLE AS $${
    "module_path": "/mnt/external/driver/trino.wasm",
    "function": "trino",
    "http_allowed_origins": ["http://127.0.0.1:18083"]
}$$ LANGUAGE wasm STABLE;
```

For `foreign_table` and `raw_sql_subquery`, pass the connection arguments by name in `driver_args`.

```sql
SELECT nationkey, name
FROM foreign_table(
    driver_udf => 'trino',
    table_name => 'nation',
    driver_args => ROW('http://127.0.0.1:18083' AS gateway_url, 'local' AS "user",
                       'tpch' AS catalog, 'tiny' AS "schema")
)
ORDER BY nationkey LIMIT 10;
```

The driver advertises the `trino` dialect. All connection arguments participate in target matching.
Planning wraps the source in a zero-row query. Execution sends the original SQL or Hyper's combined query
and validates the returned types by position. The host supplies the output aliases.

## Gateway and browser behavior

The driver uses the [direct Trino REST protocol](https://trino.io/docs/current/develop/client-protocol.html).
It submits SQL to `/v1/statement`, follows same-origin statement pages, and attempts to cancel via
`DELETE` if decoding fails with an active cursor. Each JSON page is limited to 4 MiB. Output batches
hold up to 4,096 rows and flush at roughly 1 MiB. HTTP errors are reported without automatic retries.

Gateway 23's default preflight response lacks the CORS grant. The [Caddyfile](../tests/local/Caddyfile)
allows statement requests from `http://127.0.0.1:18082` and keeps the administration API private.
It preserves the browser-facing Host so [forwarded headers](https://trinodb.github.io/trino-gateway/installation/)
keep pagination on the same origin. The local fixture does not accept bearer credentials. A deployment
using tokens needs HTTPS and must explicitly allow the `Authorization` request header in preflight
responses. Allow `POST`, `GET` and `DELETE` and the Trino headers in the Caddyfile. Respond to
`OPTIONS` before authentication and include the origin grant on error responses, too.

The driver supports booleans, integers, real, double, decimal through precision 38, character types,
UUID, IP address, JSON, varbinary, dates, time and timestamps through microseconds. Tiny integers
use Arrow Int16. Zoned timestamps must use UTC or a numeric offset. Convert other zones to UTC in SQL.
Cast unsupported types such as time with time zone to text and serialize nested values explicitly.

## Verification

Run `bazel test //...` for the native Wasm tests, browser tests, Clippy and rustfmt. The SDK
starts a [loopback fixture](../tests/server.rs) for the [browser suite](../tests/browser.mjs).
It checks planning, multiple pages and empty results without a Trino installation or credentials.
The [Hyper tests](../tests/hyper.mjs) query the same fixture with SQL in Hyper, with the hyperdb-wasm of the SDK.

### Browser tests on macOS

The SDK's build scripts use Bash associative arrays. If the system shell is Bash 3, put Bash 5
first on your PATH and pass it to the build tools. On macOS versions without a WebKit archive
in the pinned SDK, run the other browsers explicitly.

```sh
bazel test --shell_executable="$(command -v bash)" \
    --host_action_env=PATH --action_env=PATH --test_env=PATH \
    //:browser_test_chromium //:browser_test_firefox
```

### Local gateway with Caddy

The [Compose stack](../tests/local/compose.yaml) runs Trino 484, Gateway 23, disposable PostgreSQL
storage and Caddy. Trino generates TPC-H data locally. Only Caddy publishes a host port.
Use this unauthenticated setup with disposable data only.

Run these commands from the worktree root with Docker Compose, Node.js and npm installed.

```sh
docker compose -p dbdc-trino-dev -f tests/local/compose.yaml up -d --wait
deps="$(mktemp -d)"
npm install --prefix "$deps" playwright-core@1.62.1
"$deps/node_modules/.bin/playwright-core" install chromium
NODE_PATH="$deps/node_modules" node --test tests/local/cors.test.cjs
docker compose -p dbdc-trino-dev -f tests/local/compose.yaml down
```

The [CORS test](../tests/local/cors.test.cjs) uses Chromium Fetch against the real gateway. It serves
a temporary page at `http://127.0.0.1:18082`. Set `TRINO_SHELL=1` to reuse a running test page there.
It checks query results, pagination, cancellation, error responses and rejected origins and headers.

To build against a local SDK, set `common --override_module=dbdcx=/absolute/path/to/checkout` in
`.bazelrc.user`. The default [module](../MODULE.bazel) pins the same SDK as the Neon extension.
