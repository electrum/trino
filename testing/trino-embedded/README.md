# `trino-embedded`

Single-JVM embedded Trino + Apache Iceberg SQL runner built on `PlanTester` and Trino's `DataDefinitionTask` implementations.

## What It Supports

- **Iceberg DDL & DML**: `CREATE SCHEMA`, partitioned Parquet `CREATE TABLE`, `INSERT`, `CTAS`, `UPDATE`, `DELETE`, `MERGE`, `ALTER TABLE` (`ADD`/`RENAME COLUMN`, `RENAME TABLE`, `EXECUTE optimize`, `EXECUTE expire_snapshots`), `DROP TABLE`.
- **Iceberg Metadata & Time Travel**: `"table$snapshots"`, `"table$history"`, `"table$files"`, `FOR VERSION AS OF`, `TABLE(iceberg.system.table_changes(...))`, `CALL iceberg.system.rollback_to_snapshot(...)`.
- **Queries & Session Control**: `SELECT`, aggregations, cross-catalog joins (`iceberg` + `memory`), `EXPLAIN`, `SHOW`, `DESCRIBE`, `USE`, `SET SESSION`, `SET TIME ZONE`.
- **JSON Bridge**: `io.trino.embedded.EmbeddedJsonBridge` exposes a line-delimited `@@TRINO_JSON@@` stdio protocol with lossless decimal-string encoding for 64-bit `BIGINT` values (such as Iceberg snapshot IDs).

## Running Tests

```bash
./mvnw -pl testing/trino-embedded test
```

## Local Browser Playground

Serve the browser playground UI (`web/`) paired with an OpenJDK 25 Wasm runtime directory and `target/trino-embedded-boot.jar`:

```bash
node testing/trino-embedded/web/server.mjs \
  --runtime /path/to/openjdk-wasm \
  --jar testing/trino-embedded/target/trino-embedded-boot.jar \
  --port 8766
```

Optional Leyden AOT cache for faster cold boot:

```bash
node testing/trino-embedded/web/server.mjs \
  --runtime /path/to/openjdk-wasm \
  --jar testing/trino-embedded/target/trino-embedded-boot.jar \
  --aot /path/to/trino.aot \
  --port 8766
```

Open `http://127.0.0.1:8766/` in Chrome or Edge (`server.mjs` sets the required COOP/COEP headers for `SharedArrayBuffer` automatically).

## Deploying to Netlify, Cloudflare Pages, or GitHub Pages

Export a 100% self-contained static directory where every single file is **< 21 MiB** (under Cloudflare Pages' 25 MiB per-file cap and GitHub Pages' 100 MiB cap), with relative URLs (subpath-safe), a `_headers` file for Netlify/Cloudflare Pages, and `coi-serviceworker.js` for automatic COOP/COEP isolation on GitHub Pages:

```bash
node testing/trino-embedded/web/export-static.mjs \
  --runtime /path/to/openjdk-wasm \
  --jar testing/trino-embedded/target/trino-embedded-boot.jar \
  --out testing/trino-embedded/target/static-site
```

Then publish `testing/trino-embedded/target/static-site`:

- **Netlify**: Drag-and-drop `target/static-site` into [app.netlify.com/drop](https://app.netlify.com/drop), or run `npx netlify-cli deploy --prod --dir=testing/trino-embedded/target/static-site` (`_headers` sets COOP/COEP natively).
- **Cloudflare Pages**: Run `npx wrangler pages deploy testing/trino-embedded/target/static-site --project-name trino-iceberg-playground` (`_headers` sets COOP/COEP natively; every file is `< 25 MiB`).
- **GitHub Pages**: Push `target/static-site` to a `gh-pages` branch or new repo with Pages enabled (`.nojekyll` and `coi-serviceworker.js` are included; the service worker automatically injects COOP/COEP headers and preserves HTTP `206` Range requests on first load).
