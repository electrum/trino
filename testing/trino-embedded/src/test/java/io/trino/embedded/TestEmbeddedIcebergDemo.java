/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.embedded;

import io.airlift.json.JsonMapperProvider;
import io.trino.embedded.EmbeddedQueryRunner.QueryResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

final class TestEmbeddedIcebergDemo
{
    private static final JsonMapper JSON_MAPPER = new JsonMapperProvider().get();

    @Test
    void testFullIcebergDemoWorkflow(@TempDir Path tempDir)
    {
        try (EmbeddedQueryRunner runner = EmbeddedQueryRunner.builder()
                .setCatalog("iceberg")
                .setSchema("demo")
                .withIcebergCatalog("iceberg", tempDir)
                .withMemoryCatalog("memory")
                .build()) {
            // Schema + session state
            runner.execute("CREATE SCHEMA iceberg.demo");
            runner.execute("USE iceberg.demo");
            assertThat(runner.getCatalog()).contains("iceberg");
            assertThat(runner.getSchema()).contains("demo");

            // Partitioned Iceberg table + INSERT
            runner.execute(
                    """
                    CREATE TABLE orders (
                        order_id BIGINT,
                        region VARCHAR,
                        amount DOUBLE
                    )
                    WITH (
                        format = 'PARQUET',
                        partitioning = ARRAY['region']
                    )
                    """);
            runner.execute(
                    """
                    INSERT INTO orders VALUES
                        (1, 'us', 100.0),
                        (2, 'us', 250.0),
                        (3, 'eu', 175.0),
                        (4, 'apac', 320.0)
                    """);

            QueryResult initial = runner.execute("SELECT region, count(*), sum(amount) FROM orders GROUP BY region ORDER BY region");
            assertThat(initial.rows()).containsExactly(
                    List.of("apac", 1L, 320.0),
                    List.of("eu", 1L, 175.0),
                    List.of("us", 2L, 350.0));

            // Capture snapshot after INSERT for time travel (CREATE TABLE commits an initial empty snapshot, INSERT commits the second)
            QueryResult snapshotsAfterInsert = runner.execute("SELECT snapshot_id FROM \"orders$snapshots\" ORDER BY committed_at");
            assertThat(snapshotsAfterInsert.rows()).hasSize(2);
            long firstSnapshotId = (Long) snapshotsAfterInsert.rows().getLast().getFirst();

            // UPDATE + DELETE + MERGE
            runner.execute("UPDATE orders SET amount = amount + 50.0 WHERE region = 'eu'");
            runner.execute("DELETE FROM orders WHERE order_id = 1");
            runner.execute(
                    """
                    MERGE INTO orders t
                    USING (VALUES (2, 'us', 300.0), (5, 'eu', 90.0)) AS s(order_id, region, amount)
                    ON (t.order_id = s.order_id)
                    WHEN MATCHED THEN UPDATE SET amount = s.amount
                    WHEN NOT MATCHED THEN INSERT (order_id, region, amount) VALUES (s.order_id, s.region, s.amount)
                    """);

            QueryResult afterDml = runner.execute("SELECT order_id, region, amount FROM orders ORDER BY order_id");
            assertThat(afterDml.rows()).containsExactly(
                    List.of(2L, "us", 300.0),
                    List.of(3L, "eu", 225.0),
                    List.of(4L, "apac", 320.0),
                    List.of(5L, "eu", 90.0));

            // Time travel back to first snapshot
            QueryResult timeTravel = runner.execute("SELECT count(*), sum(amount) FROM orders FOR VERSION AS OF " + firstSnapshotId);
            assertThat(timeTravel.rows()).containsExactly(List.of(4L, 845.0));

            // Schema evolution (ADD COLUMN, RENAME COLUMN) + metadata tables
            runner.execute("ALTER TABLE orders ADD COLUMN status VARCHAR");
            runner.execute("ALTER TABLE orders RENAME COLUMN status TO order_status");
            runner.execute("INSERT INTO orders VALUES (6, 'us', 40.0, 'new')");

            QueryResult history = runner.execute("SELECT count(*) FROM \"orders$history\"");
            assertThat((Long) history.rows().getFirst().getFirst()).isGreaterThanOrEqualTo(5L);

            QueryResult files = runner.execute("SELECT count(*) FROM \"orders$files\"");
            assertThat((Long) files.rows().getFirst().getFirst()).isGreaterThanOrEqualTo(1L);

            // ALTER TABLE EXECUTE optimize + expire_snapshots
            runner.execute("ALTER TABLE orders EXECUTE optimize");
            runner.execute("ALTER TABLE orders EXECUTE expire_snapshots(retention_threshold => '0s')");

            // Cross-catalog join (Iceberg + Memory) + CTAS
            runner.execute("CREATE TABLE memory.default.region_names AS SELECT * FROM (VALUES ('us', 'United States'), ('eu', 'Europe'), ('apac', 'Asia-Pacific')) t(code, name)");
            QueryResult joined = runner.execute(
                    """
                    SELECT r.name, count(*) AS cnt, sum(o.amount) AS total
                    FROM iceberg.demo.orders o
                    JOIN memory.default.region_names r ON o.region = r.code
                    GROUP BY r.name
                    ORDER BY total DESC
                    """);
            assertThat(joined.rows()).containsExactly(
                    List.of("United States", 2L, 340.0),
                    List.of("Asia-Pacific", 1L, 320.0),
                    List.of("Europe", 2L, 315.0));

            // Version + EXPLAIN + SHOW TABLES + DESCRIBE + SET TIME ZONE
            assertThat(runner.execute("SELECT version()").rows()).containsExactly(List.of("485-SNAPSHOT"));

            QueryResult explain = runner.execute("EXPLAIN SELECT region, count(*), sum(amount) FROM orders GROUP BY region");
            assertThat(explain.rows()).hasSize(1);
            assertThat(explain.rows().getFirst().getFirst().toString()).contains("Aggregate");

            QueryResult showTables = runner.execute("SHOW TABLES FROM iceberg.demo");
            assertThat(showTables.rows()).contains(List.of("orders"));

            QueryResult describe = runner.execute("DESCRIBE orders");
            assertThat(describe.rows().stream().map(row -> row.getFirst().toString())).contains("order_id", "region", "amount", "order_status");

            runner.execute("SET TIME ZONE 'America/Los_Angeles'");
            assertThat(runner.getTimeZoneKey().getId()).isEqualTo("America/Los_Angeles");

            // Rename table + CALL rollback_to_snapshot + leaf table function (table_changes)
            runner.execute("CREATE TABLE temp_rename AS SELECT 1 AS id");
            runner.execute("ALTER TABLE temp_rename RENAME TO renamed_table");
            assertThat(runner.execute("SELECT id FROM renamed_table").rows()).containsExactly(List.of(1));

            runner.execute("CREATE TABLE rollback_demo (id BIGINT)");
            runner.execute("INSERT INTO rollback_demo VALUES (1)");
            long snap1 = (Long) runner.execute("SELECT snapshot_id FROM \"rollback_demo$snapshots\" ORDER BY committed_at").rows().getLast().getFirst();
            runner.execute("INSERT INTO rollback_demo VALUES (2)");
            long snap2 = (Long) runner.execute("SELECT snapshot_id FROM \"rollback_demo$snapshots\" ORDER BY committed_at").rows().getLast().getFirst();
            QueryResult changes = runner.execute("SELECT id, _change_type FROM TABLE(iceberg.system.table_changes('demo', 'rollback_demo', " + snap1 + ", " + snap2 + "))");
            assertThat(changes.rows()).containsExactly(List.of(2L, "insert"));
            runner.execute("CALL iceberg.system.rollback_to_snapshot('demo', 'rollback_demo', " + snap1 + ")");
            assertThat(runner.execute("SELECT id FROM rollback_demo").rows()).containsExactly(List.of(1L));

            // Verify lossless JSON bridge encoding for BIGINT snapshot IDs, DOUBLE, NULL, ARRAY, MAP
            EmbeddedJsonBridge bridge = new EmbeddedJsonBridge(runner);
            String jsonResponse = bridge.handleRequest("{\"id\":\"q1\",\"type\":\"query\",\"sql\":\"SELECT snapshot_id FROM \\\"orders$snapshots\\\" LIMIT 1\"}");
            JsonNode parsed = JSON_MAPPER.readTree(jsonResponse);
            assertThat(parsed.get("ok").asBoolean()).isTrue();
            JsonNode snapshotIdNode = parsed.get("rows").get(0).get(0);
            assertThat(snapshotIdNode.isString()).isTrue();
            assertThat(Long.parseLong(snapshotIdNode.asString())).isPositive();

            String aggJson = bridge.handleRequest("{\"id\":\"q2\",\"type\":\"query\",\"sql\":\"SELECT region, count(*), sum(amount), CAST(NULL AS VARCHAR), ARRAY[1, 2], MAP(ARRAY['k'], ARRAY[1.5]) FROM orders GROUP BY region ORDER BY region\"}");
            JsonNode aggParsed = JSON_MAPPER.readTree(aggJson);
            assertThat(aggParsed.get("ok").asBoolean()).isTrue();
            assertThat(aggParsed.get("rows")).hasSize(3);
        }
    }
}
