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
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.embedded.EmbeddedQueryRunner.QueryProgress;
import io.trino.embedded.EmbeddedQueryRunner.QueryResult;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.Type;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Runtime-agnostic framed JSON protocol over stdio (or direct string calls)
 * for driving {@link EmbeddedQueryRunner} from desktop JVMs or Wasm workers.
 *
 * BIGINT values are serialized as decimal strings to avoid JavaScript IEEE-754
 * 53-bit precision loss (e.g. Iceberg snapshot IDs used in FOR VERSION AS OF).
 */
public final class EmbeddedJsonBridge
        implements AutoCloseable
{
    public static final String FRAME_PREFIX = "@@TRINO_JSON@@";

    private static final Logger log = Logger.get(EmbeddedJsonBridge.class);
    private static final JsonMapper JSON_MAPPER = new JsonMapperProvider().get();

    private final EmbeddedQueryRunner runner;

    public EmbeddedJsonBridge(EmbeddedQueryRunner runner)
    {
        this.runner = requireNonNull(runner, "runner is null");
    }

    public String handleRequest(String requestJson)
    {
        return handleRequest(requestJson, _ -> {}, () -> false);
    }

    public String handleRequest(String requestJson, Consumer<String> progressFrameConsumer)
    {
        return handleRequest(requestJson, progressFrameConsumer, () -> false);
    }

    public String handleRequest(String requestJson, Consumer<String> progressFrameConsumer, BooleanSupplier cancelled)
    {
        String id = null;
        int completedStatements = 0;
        int totalStatements = 1;
        try {
            JsonNode request = JSON_MAPPER.readTree(requestJson);
            id = request.hasNonNull("id") ? request.get("id").asString() : null;
            String type = request.hasNonNull("type") ? request.get("type").asString() : "query";

            Map<String, Object> response = new LinkedHashMap<>();
            if (id != null) {
                response.put("id", id);
            }

            if ("ping".equals(type)) {
                response.put("ok", true);
                response.put("catalog", runner.getCatalog().orElse(null));
                response.put("schema", runner.getSchema().orElse(null));
                return JSON_MAPPER.writeValueAsString(response);
            }

            if ("format".equals(type)) {
                String sql = request.get("sql").asString();
                response.put("ok", true);
                response.put("sql", runner.formatSql(sql));
                return JSON_MAPPER.writeValueAsString(response);
            }

            if (!"query".equals(type)) {
                response.put("ok", false);
                response.put("error", "Unsupported request type: " + type);
                return JSON_MAPPER.writeValueAsString(response);
            }

            String requestId = id;
            String sql = request.get("sql").asString();
            List<String> statements = EmbeddedQueryRunner.splitStatements(sql);
            if (statements.isEmpty()) {
                response.put("ok", false);
                response.put("error", "Query is empty");
                return JSON_MAPPER.writeValueAsString(response);
            }

            totalStatements = statements.size();
            long scriptStartNanos = System.nanoTime();
            QueryResult lastResult = null;
            List<Map<String, Object>> statementSummaries = totalStatements > 1 ? new ArrayList<>(totalStatements) : null;

            for (int stmtIdx = 0; stmtIdx < totalStatements; stmtIdx++) {
                int oneBasedIdx = stmtIdx + 1;
                int stmtTotal = totalStatements;
                QueryResult result = runner.execute(statements.get(stmtIdx), progress -> {
                    Map<String, Object> frame = new LinkedHashMap<>();
                    if (requestId != null) {
                        frame.put("id", requestId);
                    }
                    frame.put("type", "progress");
                    if (stmtTotal > 1) {
                        frame.put("statementIndex", oneBasedIdx);
                        frame.put("statementCount", stmtTotal);
                    }
                    putProgressFields(frame, progress);
                    progressFrameConsumer.accept(JSON_MAPPER.writeValueAsString(frame));
                }, cancelled);

                completedStatements = oneBasedIdx;
                lastResult = result;
                if (statementSummaries != null) {
                    Map<String, Object> summary = new LinkedHashMap<>();
                    summary.put("index", oneBasedIdx);
                    summary.put("updateType", result.updateType().orElse(null));
                    summary.put("rowCount", result.rows().size());
                    summary.put("elapsedMs", result.elapsedMillis());
                    statementSummaries.add(summary);
                }
            }

            List<String> typeNames = new ArrayList<>(lastResult.columnTypes().size());
            for (Type columnType : lastResult.columnTypes()) {
                typeNames.add(columnType.getDisplayName());
            }

            List<List<Object>> serializedRows = new ArrayList<>(lastResult.rows().size());
            for (List<Object> row : lastResult.rows()) {
                List<Object> serializedRow = new ArrayList<>(row.size());
                for (int i = 0; i < row.size(); i++) {
                    Type columnType = i < lastResult.columnTypes().size() ? lastResult.columnTypes().get(i) : null;
                    serializedRow.add(encodeValue(row.get(i), columnType));
                }
                serializedRows.add(serializedRow);
            }

            long totalElapsedMs = totalStatements > 1
                    ? NANOSECONDS.toMillis(System.nanoTime() - scriptStartNanos)
                    : lastResult.elapsedMillis();
            response.put("ok", true);
            response.put("columns", lastResult.columnNames());
            response.put("types", typeNames);
            response.put("rows", serializedRows);
            response.put("updateType", lastResult.updateType().orElse(null));
            response.put("elapsedMs", totalElapsedMs);
            if (statementSummaries != null) {
                response.put("statementCount", totalStatements);
                response.put("statements", statementSummaries);
            }
            lastResult.stats().ifPresent(stats -> {
                Map<String, Object> statsMap = new LinkedHashMap<>();
                putProgressFields(statsMap, stats);
                response.put("stats", statsMap);
            });
            response.put("catalog", runner.getCatalog().orElse(null));
            response.put("schema", runner.getSchema().orElse(null));
            return JSON_MAPPER.writeValueAsString(response);
        }
        catch (Throwable throwable) {
            Map<String, Object> errorResponse = new LinkedHashMap<>();
            if (id != null) {
                errorResponse.put("id", id);
            }
            errorResponse.put("ok", false);
            errorResponse.put("error", throwable.getMessage() != null ? throwable.getMessage() : throwable.toString());
            errorResponse.put("errorType", throwable.getClass().getSimpleName());
            if (totalStatements > 1) {
                errorResponse.put("failedStatementIndex", completedStatements + 1);
                errorResponse.put("statementCount", totalStatements);
                errorResponse.put("catalog", runner.getCatalog().orElse(null));
                errorResponse.put("schema", runner.getSchema().orElse(null));
            }
            return JSON_MAPPER.writeValueAsString(errorResponse);
        }
    }

    private static void putProgressFields(Map<String, Object> target, QueryProgress progress)
    {
        target.put("queryId", progress.queryId());
        target.put("state", progress.state());
        target.put("elapsedMs", progress.elapsedMillis());
        target.put("planningMs", progress.planningMillis());
        target.put("processedRows", progress.processedRows());
        target.put("processedBytes", progress.processedBytes());
        target.put("outputRows", progress.outputRows());
        target.put("writtenBytes", progress.writtenBytes());
        target.put("completedDrivers", progress.completedDrivers());
        target.put("totalDrivers", progress.totalDrivers());
        target.put("runningDrivers", progress.runningDrivers());
        target.put("cpuTimeMs", progress.cpuTimeMillis());
        target.put("memoryBytes", progress.memoryBytes());
        target.put("peakMemoryBytes", progress.peakMemoryBytes());
    }

    private static Object encodeValue(Object value, Type type)
    {
        if (value == null) {
            return null;
        }
        // Encode BIGINT (and arbitrary Long) as decimal string to preserve 64-bit precision in JS
        if (type instanceof BigintType || value instanceof Long) {
            return value.toString();
        }
        if (value instanceof Boolean || value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return value;
        }
        if (value instanceof Double d) {
            return Double.isFinite(d) ? d : d.toString();
        }
        if (value instanceof Float f) {
            return Float.isFinite(f) ? f : f.toString();
        }
        if (value instanceof byte[] bytes) {
            return Base64.getEncoder().encodeToString(bytes);
        }
        if (value instanceof List<?> list) {
            List<Object> encoded = new ArrayList<>(list.size());
            for (Object item : list) {
                encoded.add(encodeValue(item, null));
            }
            return encoded;
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> encoded = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                encoded.put(String.valueOf(entry.getKey()), encodeValue(entry.getValue(), null));
            }
            return encoded;
        }
        return value.toString();
    }

    @Override
    public void close()
    {
        runner.close();
    }

    private record ActiveQuery(String id, AtomicBoolean cancelled, AtomicReference<Thread> thread) {}

    public static void main(String[] args)
            throws IOException
    {
        long startTime = System.nanoTime();
        Path warehouseDir = args.length > 0 ? Path.of(args[0]) : Files.createTempDirectory("trino-embedded-warehouse");
        Files.createDirectories(warehouseDir);

        try (EmbeddedQueryRunner runner = EmbeddedQueryRunner.builder()
                .setCatalog("iceberg")
                .setSchema("demo")
                .withIcebergCatalog("iceberg", warehouseDir)
                .withMemoryCatalog("memory")
                .withTpcdsCatalog("tpcds")
                .build();
                EmbeddedJsonBridge bridge = new EmbeddedJsonBridge(runner)) {
            runner.execute("CREATE SCHEMA IF NOT EXISTS iceberg.demo");
            log.info("Server startup completed in %s", Duration.nanosSince(startTime).convertToMostSuccinctTimeUnit());
            log.info("======== SERVER STARTED ========");
            // Write directly to FileDescriptor.out so Airlift Logging's System.out redirect does not prefix JSON frames
            PrintWriter out = new PrintWriter(new FileOutputStream(FileDescriptor.out), true, UTF_8);
            Object outLock = new Object();
            Consumer<String> emitFrame = payload -> {
                synchronized (outLock) {
                    out.println(FRAME_PREFIX + payload);
                }
            };
            emitFrame.accept("{\"ready\":true,\"catalog\":\"iceberg\",\"schema\":\"demo\"}");

            ExecutorService queryExecutor = Executors.newSingleThreadExecutor(runnable -> {
                Thread thread = new Thread(runnable, "trino-embedded-query");
                thread.setDaemon(true);
                return thread;
            });
            AtomicReference<ActiveQuery> activeQuery = new AtomicReference<>();

            try {
                BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, UTF_8));
                String line;
                while ((line = reader.readLine()) != null) {
                    if (line.isBlank()) {
                        continue;
                    }
                    if ("exit".equalsIgnoreCase(line.trim())) {
                        break;
                    }

                    String requestId = null;
                    String requestType = "query";
                    try {
                        JsonNode req = JSON_MAPPER.readTree(line);
                        requestId = req.hasNonNull("id") ? req.get("id").asString() : null;
                        requestType = req.hasNonNull("type") ? req.get("type").asString() : "query";
                    }
                    catch (Exception _) {
                        // Let handleRequest return a structured JSON error
                    }

                    if ("cancel".equals(requestType)) {
                        ActiveQuery current = activeQuery.get();
                        boolean signaled = false;
                        if (current != null && (requestId == null || requestId.equals(current.id()))) {
                            current.cancelled().set(true);
                            Thread runningThread = current.thread().get();
                            if (runningThread != null) {
                                runningThread.interrupt();
                            }
                            signaled = true;
                        }
                        Map<String, Object> ack = new LinkedHashMap<>();
                        if (requestId != null) {
                            ack.put("id", requestId);
                        }
                        ack.put("type", "cancelAck");
                        ack.put("ok", true);
                        ack.put("signaled", signaled);
                        emitFrame.accept(JSON_MAPPER.writeValueAsString(ack));
                        continue;
                    }

                    String requestLine = line;
                    String reqId = requestId;
                    ActiveQuery queryToken = new ActiveQuery(reqId, new AtomicBoolean(false), new AtomicReference<>());
                    queryExecutor.submit(() -> {
                        queryToken.thread().set(Thread.currentThread());
                        activeQuery.set(queryToken);
                        try {
                            String responseJson = bridge.handleRequest(requestLine, emitFrame, queryToken.cancelled()::get);
                            emitFrame.accept(responseJson);
                        }
                        finally {
                            activeQuery.compareAndSet(queryToken, null);
                            Thread.interrupted();
                        }
                    });
                }
            }
            finally {
                queryExecutor.shutdown();
                try {
                    queryExecutor.awaitTermination(30, TimeUnit.SECONDS);
                }
                catch (InterruptedException _) {
                    Thread.currentThread().interrupt();
                }
                queryExecutor.shutdownNow();
            }
        }
    }
}
