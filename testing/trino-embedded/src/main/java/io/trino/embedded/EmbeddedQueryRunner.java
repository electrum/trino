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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.Session;
import io.trino.Session.SessionBuilder;
import io.trino.exchange.ExchangeMetricsCollector;
import io.trino.execution.AddColumnTask;
import io.trino.execution.CallTask;
import io.trino.execution.CommentTask;
import io.trino.execution.CreateBranchTask;
import io.trino.execution.CreateSchemaTask;
import io.trino.execution.CreateTableTask;
import io.trino.execution.CreateViewTask;
import io.trino.execution.DataDefinitionTask;
import io.trino.execution.DropBranchTask;
import io.trino.execution.DropColumnTask;
import io.trino.execution.DropSchemaTask;
import io.trino.execution.DropTableTask;
import io.trino.execution.DropViewTask;
import io.trino.execution.FastForwardBranchTask;
import io.trino.execution.QueryIdGenerator;
import io.trino.execution.QueryInfo;
import io.trino.execution.QueryPreparer;
import io.trino.execution.QueryPreparer.PreparedQuery;
import io.trino.execution.QueryState;
import io.trino.execution.QueryStateMachine;
import io.trino.execution.RenameColumnTask;
import io.trino.execution.RenameSchemaTask;
import io.trino.execution.RenameTableTask;
import io.trino.execution.ResetSessionTask;
import io.trino.execution.SessionPropertyEvaluator;
import io.trino.execution.SetColumnTypeTask;
import io.trino.execution.SetPropertiesTask;
import io.trino.execution.SetSessionTask;
import io.trino.execution.SetTimeZoneTask;
import io.trino.execution.TruncateTableTask;
import io.trino.execution.UseTask;
import io.trino.execution.warnings.WarningCollector;
import io.trino.metadata.Metadata;
import io.trino.operator.OutputFactory;
import io.trino.operator.TaskStats;
import io.trino.plugin.iceberg.IcebergPlugin;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.plugin.tpcds.TpcdsPlugin;
import io.trino.security.AccessControl;
import io.trino.spi.NodeVersion;
import io.trino.spi.Page;
import io.trino.spi.Plugin;
import io.trino.spi.TrinoException;
import io.trino.spi.resourcegroups.ResourceGroupId;
import io.trino.spi.security.Identity;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.SqlEnvironmentConfig;
import io.trino.sql.SqlFormatter;
import io.trino.sql.analyzer.AnalyzerFactory;
import io.trino.sql.tree.AddColumn;
import io.trino.sql.tree.Call;
import io.trino.sql.tree.Comment;
import io.trino.sql.tree.CreateBranch;
import io.trino.sql.tree.CreateSchema;
import io.trino.sql.tree.CreateTable;
import io.trino.sql.tree.CreateView;
import io.trino.sql.tree.DropBranch;
import io.trino.sql.tree.DropColumn;
import io.trino.sql.tree.DropSchema;
import io.trino.sql.tree.DropTable;
import io.trino.sql.tree.DropView;
import io.trino.sql.tree.FastForwardBranch;
import io.trino.sql.tree.RenameColumn;
import io.trino.sql.tree.RenameSchema;
import io.trino.sql.tree.RenameTable;
import io.trino.sql.tree.ResetSession;
import io.trino.sql.tree.SetColumnType;
import io.trino.sql.tree.SetProperties;
import io.trino.sql.tree.SetSession;
import io.trino.sql.tree.SetTimeZone;
import io.trino.sql.tree.Statement;
import io.trino.sql.tree.TruncateTable;
import io.trino.sql.tree.Use;
import io.trino.testing.PageConsumerOperator.PageConsumerOutputFactory;
import io.trino.testing.PlanTester;
import io.trino.testing.PlanTester.Output;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.SystemSessionProperties.TIME_ZONE_ID;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.USER_CANCELED;
import static io.trino.util.StatementUtils.getQueryType;
import static io.trino.util.StatementUtils.isDataDefinitionStatement;
import static io.trino.util.StatementUtils.isTransactionControlStatement;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

public final class EmbeddedQueryRunner
        implements AutoCloseable
{
    private static final URI EMBEDDED_SELF_URI = URI.create("http://embedded.trino.local");
    private static final ResourceGroupId EMBEDDED_RESOURCE_GROUP = new ResourceGroupId("embedded");

    private final PlanTester planTester;
    private final NodeVersion nodeVersion;
    private final QueryIdGenerator queryIdGenerator = new QueryIdGenerator();
    private final Map<Class<? extends Statement>, DataDefinitionTask<?>> dataDefinitionTasks;
    private final boolean icebergInstalled;
    private final boolean memoryInstalled;

    private Optional<String> catalog;
    private Optional<String> schema;
    private TimeZoneKey timeZoneKey;
    private final Map<String, String> systemProperties = new LinkedHashMap<>();
    private final Map<String, Map<String, String>> catalogProperties = new LinkedHashMap<>();

    public static Builder builder()
    {
        return new Builder();
    }

    private EmbeddedQueryRunner(
            Optional<String> initialCatalog,
            Optional<String> initialSchema,
            TimeZoneKey initialTimeZoneKey,
            int taskConcurrency,
            int taskMaxWriterCount,
            int expressionCacheSize,
            NodeVersion nodeVersion,
            List<Plugin> extraPlugins,
            List<CatalogSpec> catalogs,
            boolean installIceberg,
            boolean installMemory,
            boolean installTpcds)
    {
        this.catalog = requireNonNull(initialCatalog, "initialCatalog is null");
        this.schema = requireNonNull(initialSchema, "initialSchema is null");
        this.timeZoneKey = requireNonNull(initialTimeZoneKey, "initialTimeZoneKey is null");
        this.nodeVersion = requireNonNull(nodeVersion, "nodeVersion is null");
        this.icebergInstalled = installIceberg;
        this.memoryInstalled = installMemory;

        Identity identity = Identity.ofUser("trino");
        Session initialSession = Session.builder(new io.trino.metadata.SessionPropertyManager())
                .setQueryId(queryIdGenerator.createNextQueryId())
                .setIdentity(identity)
                .setOriginalIdentity(identity)
                .setSource("trino-embedded")
                .setCatalog(initialCatalog.orElse(null))
                .setSchema(initialSchema.orElse(null))
                .setTimeZoneKey(initialTimeZoneKey)
                .setLocale(Locale.ENGLISH)
                .build();

        this.planTester = PlanTester.builder(initialSession)
                .setTaskConcurrency(taskConcurrency)
                .setTaskMaxWriterCount(taskMaxWriterCount)
                .setExpressionCacheSize(expressionCacheSize)
                .setValidateFormattedSql(false)
                .setNodeVersion(nodeVersion)
                .build();

        if (installIceberg) {
            planTester.installPlugin(new IcebergPlugin());
        }
        if (installMemory) {
            planTester.installPlugin(new MemoryPlugin());
        }
        if (installTpcds) {
            planTester.installPlugin(new TpcdsPlugin());
        }
        for (Plugin plugin : extraPlugins) {
            planTester.installPlugin(plugin);
        }
        for (CatalogSpec spec : catalogs) {
            planTester.createCatalog(spec.catalogName(), spec.connectorName(), spec.properties());
        }

        this.dataDefinitionTasks = createDataDefinitionTasks(planTester);
    }

    public String formatSql(String sql)
    {
        List<String> statements = splitStatements(sql);
        if (statements.isEmpty()) {
            return sql.trim();
        }
        List<String> formatted = new ArrayList<>(statements.size());
        for (String statementSql : statements) {
            Statement statement = planTester.getSqlParser().createStatement(statementSql);
            formatted.add(SqlFormatter.formatSql(statement).trim());
        }
        if (formatted.size() == 1) {
            return formatted.getFirst();
        }
        return String.join(";\n\n", formatted) + ";";
    }

    public static List<String> splitStatements(String sql)
    {
        requireNonNull(sql, "sql is null");
        List<String> statements = new ArrayList<>();
        int length = sql.length();
        int start = 0;
        boolean inSingleQuote = false;
        boolean inDoubleQuote = false;
        boolean inLineComment = false;
        boolean inBlockComment = false;

        for (int i = 0; i < length; i++) {
            char c = sql.charAt(i);
            char next = i + 1 < length ? sql.charAt(i + 1) : '\0';

            if (inLineComment) {
                if (c == '\n') {
                    inLineComment = false;
                }
                continue;
            }
            if (inBlockComment) {
                if (c == '*' && next == '/') {
                    inBlockComment = false;
                    i++;
                }
                continue;
            }
            if (inSingleQuote) {
                if (c == '\'') {
                    if (next == '\'') {
                        i++;
                    }
                    else {
                        inSingleQuote = false;
                    }
                }
                continue;
            }
            if (inDoubleQuote) {
                if (c == '"') {
                    if (next == '"') {
                        i++;
                    }
                    else {
                        inDoubleQuote = false;
                    }
                }
                continue;
            }

            if (c == '-' && next == '-') {
                inLineComment = true;
                i++;
            }
            else if (c == '/' && next == '*') {
                inBlockComment = true;
                i++;
            }
            else if (c == '\'') {
                inSingleQuote = true;
            }
            else if (c == '"') {
                inDoubleQuote = true;
            }
            else if (c == ';') {
                String candidate = sql.substring(start, i).trim();
                if (hasNonCommentSql(candidate)) {
                    statements.add(candidate);
                }
                start = i + 1;
            }
        }

        String tail = sql.substring(start).trim();
        if (hasNonCommentSql(tail)) {
            statements.add(tail);
        }
        return ImmutableList.copyOf(statements);
    }

    private static boolean hasNonCommentSql(String sql)
    {
        int length = sql.length();
        boolean inLineComment = false;
        boolean inBlockComment = false;
        for (int i = 0; i < length; i++) {
            char c = sql.charAt(i);
            char next = i + 1 < length ? sql.charAt(i + 1) : '\0';
            if (inLineComment) {
                if (c == '\n') {
                    inLineComment = false;
                }
            }
            else if (inBlockComment) {
                if (c == '*' && next == '/') {
                    inBlockComment = false;
                    i++;
                }
            }
            else if (c == '-' && next == '-') {
                inLineComment = true;
                i++;
            }
            else if (c == '/' && next == '*') {
                inBlockComment = true;
                i++;
            }
            else if (!Character.isWhitespace(c)) {
                return true;
            }
        }
        return false;
    }

    public QueryResult execute(String sql)
    {
        return execute(sql, _ -> {}, () -> false);
    }

    public QueryResult execute(String sql, Consumer<QueryProgress> progressListener)
    {
        return execute(sql, progressListener, () -> false);
    }

    public QueryResult execute(String sql, Consumer<QueryProgress> progressListener, BooleanSupplier cancelled)
    {
        requireNonNull(progressListener, "progressListener is null");
        requireNonNull(cancelled, "cancelled is null");
        checkNotCanceled(cancelled);
        long startNanos = System.nanoTime();
        Session statementSession = createStatementSession();
        progressListener.accept(QueryProgress.planning(statementSession.getQueryId().toString(), 0));
        PreparedQuery preparedQuery = new QueryPreparer(planTester.getSqlParser()).prepareQuery(statementSession, sql);
        Statement statement = preparedQuery.getStatement();

        if (isTransactionControlStatement(statement)) {
            throw new TrinoException(NOT_SUPPORTED, "Explicit transactions are not supported in embedded autocommit mode");
        }

        if (isDataDefinitionStatement(statement.getClass())) {
            return executeDataDefinition(statementSession, sql, preparedQuery, startNanos, progressListener, cancelled);
        }

        String queryId = statementSession.getQueryId().toString();
        AtomicLong planningMillis = new AtomicLong();
        AtomicReference<TaskStats> lastTaskStats = new AtomicReference<>();

        MaterializedQueryOutput output;
        try {
            output = planTester.inTransaction(statementSession, txSession ->
                    planTester.executePlan(
                            txSession,
                            session -> {
                                checkNotCanceled(cancelled);
                                long planStart = System.nanoTime();
                                io.trino.sql.planner.Plan plan = planTester.createPlan(session, sql);
                                planningMillis.set(NANOSECONDS.toMillis(System.nanoTime() - planStart));
                                checkNotCanceled(cancelled);
                                return plan;
                            },
                            new MaterializedOutput(cancelled),
                            taskStats -> {
                                checkNotCanceled(cancelled);
                                lastTaskStats.set(taskStats);
                                progressListener.accept(fromTaskStats(
                                        queryId,
                                        "RUNNING",
                                        NANOSECONDS.toMillis(System.nanoTime() - startNanos),
                                        planningMillis.get(),
                                        taskStats));
                            }));
        }
        catch (Throwable throwable) {
            if (cancelled.getAsBoolean()) {
                Thread.interrupted();
                throw new TrinoException(USER_CANCELED, "Query was canceled");
            }
            throw throwable;
        }

        long elapsedMs = NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        QueryProgress finalStats = lastTaskStats.get() != null
                ? fromTaskStats(queryId, "FINISHED", elapsedMs, planningMillis.get(), lastTaskStats.get())
                : QueryProgress.finished(queryId, elapsedMs, planningMillis.get(), output.rows().size());
        return new QueryResult(
                output.columnNames(),
                output.columnTypes(),
                output.rows(),
                Optional.empty(),
                OptionalLong.empty(),
                elapsedMs,
                Optional.of(finalStats));
    }

    private static void checkNotCanceled(BooleanSupplier cancelled)
    {
        if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
            Thread.interrupted();
            throw new TrinoException(USER_CANCELED, "Query was canceled");
        }
    }

    private QueryResult executeDataDefinition(
            Session statementSession,
            String sql,
            PreparedQuery preparedQuery,
            long startNanos,
            Consumer<QueryProgress> progressListener,
            BooleanSupplier cancelled)
    {
        Statement statement = preparedQuery.getStatement();
        DataDefinitionTask<?> rawTask = dataDefinitionTasks.get(statement.getClass());
        if (rawTask == null) {
            throw new TrinoException(NOT_SUPPORTED, "Unsupported DDL statement: " + statement.getClass().getSimpleName());
        }

        String queryId = statementSession.getQueryId().toString();
        progressListener.accept(QueryProgress.runningDdl(queryId, NANOSECONDS.toMillis(System.nanoTime() - startNanos)));

        PlannerContext plannerContext = planTester.getPlannerContext();
        QueryStateMachine stateMachine = QueryStateMachine.begin(
                Optional.empty(),
                sql,
                preparedQuery.getPrepareSql(),
                statementSession,
                EMBEDDED_SELF_URI,
                EMBEDDED_RESOURCE_GROUP,
                false,
                planTester.getTransactionManager(),
                planTester.getAccessControl(),
                planTester.getNotificationExecutor(),
                plannerContext.getMetadata(),
                WarningCollector.NOOP,
                createPlanOptimizersStatsCollector(),
                new ExchangeMetricsCollector(ImmutableList::of, Duration.ofSeconds(1)),
                getQueryType(statement),
                false,
                Optional.empty(),
                nodeVersion);

        try {
            if (stateMachine.transitionToRunning()) {
                checkNotCanceled(cancelled);
                ListenableFuture<Void> future = executeTask(rawTask, statement, stateMachine, preparedQuery);
                getFutureValue(future);
                checkNotCanceled(cancelled);
                stateMachine.transitionToFinishing();
            }
        }
        catch (Throwable throwable) {
            if (cancelled.getAsBoolean()) {
                Thread.interrupted();
                stateMachine.transitionToFailed(new TrinoException(USER_CANCELED, "Query was canceled"));
            }
            else {
                stateMachine.transitionToFailed(throwable);
            }
        }

        stateMachine.resultsConsumed();
        awaitTerminalState(stateMachine);

        QueryInfo queryInfo = stateMachine.getFinalQueryInfo()
                .orElseGet(() -> stateMachine.updateQueryInfo(Optional.empty()));
        if (queryInfo.getFailureInfo() != null) {
            throw queryInfo.getFailureInfo().toException();
        }

        applySessionUpdates(queryInfo);

        long elapsedMs = NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        return new QueryResult(
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.ofNullable(queryInfo.getUpdateType()),
                OptionalLong.empty(),
                elapsedMs,
                Optional.of(QueryProgress.finished(queryId, elapsedMs, 0, 0)));
    }

    private static QueryProgress fromTaskStats(String queryId, String state, long elapsedMillis, long planningMillis, TaskStats taskStats)
    {
        long processedRows = Math.max(taskStats.processedInputPositions(), taskStats.physicalInputPositions());
        long processedBytes = Math.max(taskStats.processedInputDataSize().toBytes(), taskStats.physicalInputDataSize().toBytes());
        return new QueryProgress(
                queryId,
                state,
                elapsedMillis,
                planningMillis,
                processedRows,
                processedBytes,
                taskStats.outputPositions(),
                taskStats.physicalWrittenDataSize().toBytes(),
                taskStats.completedDrivers(),
                taskStats.totalDrivers(),
                taskStats.runningDrivers(),
                taskStats.totalCpuTime().toMillis(),
                taskStats.userMemoryReservation().toBytes(),
                taskStats.peakUserMemoryReservation().toBytes());
    }

    @SuppressWarnings("unchecked")
    private static <T extends Statement> ListenableFuture<Void> executeTask(
            DataDefinitionTask<?> rawTask,
            Statement statement,
            QueryStateMachine stateMachine,
            PreparedQuery preparedQuery)
    {
        DataDefinitionTask<T> task = (DataDefinitionTask<T>) rawTask;
        return task.execute((T) statement, stateMachine, preparedQuery.getParameters(), WarningCollector.NOOP);
    }

    private static void awaitTerminalState(QueryStateMachine stateMachine)
    {
        QueryState state = stateMachine.getQueryState();
        while (!state.isDone()) {
            state = getFutureValue(stateMachine.getStateChange(state));
        }
    }

    private void applySessionUpdates(QueryInfo queryInfo)
    {
        queryInfo.getSetCatalog().ifPresent(newCatalog -> {
            this.catalog = Optional.of(newCatalog);
            if (queryInfo.getSetSchema().isEmpty()) {
                this.schema = Optional.empty();
            }
        });
        queryInfo.getSetSchema().ifPresent(newSchema -> this.schema = Optional.of(newSchema));

        for (Map.Entry<String, String> entry : queryInfo.getSetSessionProperties().entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            int dotIndex = key.indexOf('.');
            if (dotIndex < 0) {
                systemProperties.put(key, value);
                if (TIME_ZONE_ID.equals(key)) {
                    this.timeZoneKey = TimeZoneKey.getTimeZoneKey(value);
                }
            }
            else {
                String catalogName = key.substring(0, dotIndex);
                String propertyName = key.substring(dotIndex + 1);
                catalogProperties.computeIfAbsent(catalogName, _ -> new LinkedHashMap<>()).put(propertyName, value);
            }
        }

        for (String key : queryInfo.getResetSessionProperties()) {
            int dotIndex = key.indexOf('.');
            if (dotIndex < 0) {
                systemProperties.remove(key);
                if (TIME_ZONE_ID.equals(key)) {
                    this.timeZoneKey = TimeZoneKey.UTC_KEY;
                }
            }
            else {
                String catalogName = key.substring(0, dotIndex);
                String propertyName = key.substring(dotIndex + 1);
                Map<String, String> props = catalogProperties.get(catalogName);
                if (props != null) {
                    props.remove(propertyName);
                }
            }
        }
    }

    private Session createStatementSession()
    {
        Identity identity = Identity.ofUser("trino");
        SessionBuilder builder = Session.builder(planTester.getSessionPropertyManager())
                .setQueryId(queryIdGenerator.createNextQueryId())
                .setIdentity(identity)
                .setOriginalIdentity(identity)
                .setSource("trino-embedded")
                .setTimeZoneKey(timeZoneKey)
                .setLocale(Locale.ENGLISH)
                .setStart(Instant.now());

        catalog.ifPresent(builder::setCatalog);
        schema.ifPresent(builder::setSchema);
        systemProperties.forEach(builder::setSystemProperty);
        catalogProperties.forEach((catalogName, props) ->
                props.forEach((name, value) -> builder.setCatalogSessionProperty(catalogName, name, value)));

        return builder.build();
    }

    public Optional<String> getCatalog()
    {
        return catalog;
    }

    public Optional<String> getSchema()
    {
        return schema;
    }

    public TimeZoneKey getTimeZoneKey()
    {
        return timeZoneKey;
    }

    public PlanTester getPlanTester()
    {
        return planTester;
    }

    @Override
    public void close()
    {
        planTester.close();
    }

    private static Map<Class<? extends Statement>, DataDefinitionTask<?>> createDataDefinitionTasks(PlanTester planTester)
    {
        PlannerContext plannerContext = planTester.getPlannerContext();
        Metadata metadata = plannerContext.getMetadata();
        AccessControl accessControl = planTester.getAccessControl();
        AnalyzerFactory analyzerFactory = planTester.createAnalyzerFactory();
        SessionPropertyEvaluator sessionPropertyEvaluator = new SessionPropertyEvaluator(
                plannerContext,
                accessControl,
                planTester.getSessionPropertyManager(),
                new SqlEnvironmentConfig());

        Map<Class<? extends Statement>, DataDefinitionTask<?>> tasks = new HashMap<>();
        tasks.put(CreateSchema.class, new CreateSchemaTask(plannerContext, accessControl, planTester.getSchemaPropertyManager()));
        tasks.put(DropSchema.class, new DropSchemaTask(metadata, accessControl));
        tasks.put(RenameSchema.class, new RenameSchemaTask(metadata, accessControl));
        tasks.put(CreateTable.class, new CreateTableTask(plannerContext, accessControl, planTester.getColumnPropertyManager(), planTester.getTablePropertyManager()));
        tasks.put(DropTable.class, new DropTableTask(metadata, accessControl));
        tasks.put(RenameTable.class, new RenameTableTask(metadata, accessControl));
        tasks.put(AddColumn.class, new AddColumnTask(plannerContext, accessControl, planTester.getColumnPropertyManager()));
        tasks.put(DropColumn.class, new DropColumnTask(metadata, accessControl));
        tasks.put(RenameColumn.class, new RenameColumnTask(metadata, accessControl));
        tasks.put(SetColumnType.class, new SetColumnTypeTask(metadata, plannerContext.getTypeManager(), accessControl));
        tasks.put(SetProperties.class, new SetPropertiesTask(plannerContext, accessControl, planTester.getTablePropertyManager(), planTester.getMaterializedViewPropertyManager()));
        tasks.put(Comment.class, new CommentTask(metadata, accessControl));
        tasks.put(TruncateTable.class, new TruncateTableTask(metadata, accessControl));
        tasks.put(CreateView.class, new CreateViewTask(plannerContext, accessControl, planTester.getSqlParser(), analyzerFactory, planTester.getViewPropertyManager()));
        tasks.put(DropView.class, new DropViewTask(metadata, accessControl));
        tasks.put(CreateBranch.class, new CreateBranchTask(plannerContext, metadata, accessControl, planTester.getBranchPropertyManager()));
        tasks.put(DropBranch.class, new DropBranchTask(metadata, accessControl));
        tasks.put(FastForwardBranch.class, new FastForwardBranchTask(metadata, accessControl));
        tasks.put(Call.class, new CallTask(planTester.getTransactionManager(), plannerContext, accessControl, planTester.getProcedureRegistry()));
        tasks.put(Use.class, new UseTask(metadata, accessControl));
        tasks.put(SetSession.class, new SetSessionTask(sessionPropertyEvaluator, accessControl));
        tasks.put(ResetSession.class, new ResetSessionTask(metadata, planTester.getSessionPropertyManager()));
        tasks.put(SetTimeZone.class, new SetTimeZoneTask(plannerContext, accessControl));
        return ImmutableMap.copyOf(tasks);
    }

    public record QueryProgress(
            String queryId,
            String state,
            long elapsedMillis,
            long planningMillis,
            long processedRows,
            long processedBytes,
            long outputRows,
            long writtenBytes,
            int completedDrivers,
            int totalDrivers,
            int runningDrivers,
            long cpuTimeMillis,
            long memoryBytes,
            long peakMemoryBytes)
    {
        public static QueryProgress planning(String queryId, long elapsedMillis)
        {
            return new QueryProgress(queryId, "PLANNING", elapsedMillis, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        }

        public static QueryProgress runningDdl(String queryId, long elapsedMillis)
        {
            return new QueryProgress(queryId, "RUNNING", elapsedMillis, 0, 0, 0, 0, 0, 0, 1, 1, 0, 0, 0);
        }

        public static QueryProgress finished(String queryId, long elapsedMillis, long planningMillis, long outputRows)
        {
            return new QueryProgress(queryId, "FINISHED", elapsedMillis, planningMillis, 0, 0, outputRows, 0, 0, 0, 0, 0, 0, 0);
        }
    }

    public record QueryResult(
            List<String> columnNames,
            List<Type> columnTypes,
            List<List<Object>> rows,
            Optional<String> updateType,
            OptionalLong updateCount,
            long elapsedMillis,
            Optional<QueryProgress> stats)
    {
        public QueryResult(
                List<String> columnNames,
                List<Type> columnTypes,
                List<List<Object>> rows,
                Optional<String> updateType,
                OptionalLong updateCount,
                long elapsedMillis)
        {
            this(columnNames, columnTypes, rows, updateType, updateCount, elapsedMillis, Optional.empty());
        }
    }

    private record MaterializedQueryOutput(
            List<String> columnNames,
            List<Type> columnTypes,
            List<List<Object>> rows) {}

    private static final class MaterializedOutput
            implements Output<MaterializedQueryOutput>
    {
        private final BooleanSupplier cancelled;
        private List<Type> columnTypes = ImmutableList.of();
        private final List<List<Object>> rows = new ArrayList<>();

        private MaterializedOutput(BooleanSupplier cancelled)
        {
            this.cancelled = requireNonNull(cancelled, "cancelled is null");
        }

        @Override
        public OutputFactory outputFactory()
        {
            return new PageConsumerOutputFactory(types -> {
                this.columnTypes = ImmutableList.copyOf(types);
                return this::consumePage;
            });
        }

        private void consumePage(Page page)
        {
            checkNotCanceled(cancelled);
            int channelCount = page.getChannelCount();
            checkState(channelCount == columnTypes.size(), "Expected %s channels, got %s", columnTypes.size(), channelCount);
            for (int position = 0; position < page.getPositionCount(); position++) {
                List<Object> row = new ArrayList<>(channelCount);
                for (int channel = 0; channel < channelCount; channel++) {
                    row.add(columnTypes.get(channel).getObjectValue(page.getBlock(channel), position));
                }
                rows.add(row);
            }
        }

        @Override
        public MaterializedQueryOutput result(List<String> columnNames)
        {
            return new MaterializedQueryOutput(ImmutableList.copyOf(columnNames), columnTypes, rows);
        }
    }

    private record CatalogSpec(String catalogName, String connectorName, Map<String, String> properties) {}

    public static final class Builder
    {
        private Optional<String> catalog = Optional.empty();
        private Optional<String> schema = Optional.empty();
        private TimeZoneKey timeZoneKey = TimeZoneKey.UTC_KEY;
        private int taskConcurrency = 1;
        private int taskMaxWriterCount = 1;
        private int expressionCacheSize = 1000;
        private NodeVersion nodeVersion = detectNodeVersion();
        private final List<Plugin> extraPlugins = new ArrayList<>();
        private final List<CatalogSpec> catalogs = new ArrayList<>();
        private boolean installIceberg;
        private boolean installMemory;
        private boolean installTpcds;

        private Builder() {}

        public Builder setCatalog(String catalog)
        {
            this.catalog = Optional.of(requireNonNull(catalog, "catalog is null"));
            return this;
        }

        public Builder setSchema(String schema)
        {
            this.schema = Optional.of(requireNonNull(schema, "schema is null"));
            return this;
        }

        public Builder setTimeZoneKey(TimeZoneKey timeZoneKey)
        {
            this.timeZoneKey = requireNonNull(timeZoneKey, "timeZoneKey is null");
            return this;
        }

        public Builder setTaskConcurrency(int taskConcurrency)
        {
            this.taskConcurrency = taskConcurrency;
            return this;
        }

        public Builder setTaskMaxWriterCount(int taskMaxWriterCount)
        {
            this.taskMaxWriterCount = taskMaxWriterCount;
            return this;
        }

        public Builder setExpressionCacheSize(int expressionCacheSize)
        {
            this.expressionCacheSize = expressionCacheSize;
            return this;
        }

        public Builder setNodeVersion(NodeVersion nodeVersion)
        {
            this.nodeVersion = requireNonNull(nodeVersion, "nodeVersion is null");
            return this;
        }

        public Builder addPlugin(Plugin plugin)
        {
            this.extraPlugins.add(requireNonNull(plugin, "plugin is null"));
            return this;
        }

        public Builder addCatalog(String catalogName, String connectorName, Map<String, String> properties)
        {
            this.catalogs.add(new CatalogSpec(catalogName, connectorName, ImmutableMap.copyOf(properties)));
            return this;
        }

        public Builder withIcebergCatalog(String catalogName, Path warehouseDir)
        {
            return withIcebergCatalog(catalogName, warehouseDir, ImmutableMap.of());
        }

        public Builder withIcebergCatalog(String catalogName, Path warehouseDir, Map<String, String> extraProperties)
        {
            this.installIceberg = true;
            Map<String, String> properties = new LinkedHashMap<>();
            properties.put("iceberg.catalog.type", "TESTING_FILE_METASTORE");
            properties.put("fs.local.enabled", "true");
            properties.put("local.location", warehouseDir.toAbsolutePath().toString());
            properties.put("hive.metastore.catalog.dir", "local:///" + catalogName);
            properties.put("fs.tracking.enabled", "false");
            properties.put("iceberg.extended-statistics.collect-on-write", "false");
            properties.put("iceberg.compression-codec", "GZIP");
            properties.put("iceberg.expire-snapshots.min-retention", "0s");
            properties.put("iceberg.remove-orphan-files.min-retention", "0s");
            properties.putAll(extraProperties);
            return addCatalog(catalogName, "iceberg", properties);
        }

        public Builder withMemoryCatalog(String catalogName)
        {
            this.installMemory = true;
            return addCatalog(catalogName, "memory", ImmutableMap.of());
        }

        public Builder withTpcdsCatalog(String catalogName)
        {
            this.installTpcds = true;
            return addCatalog(catalogName, "tpcds", ImmutableMap.of("tpcds.splits-per-node", "1"));
        }

        public EmbeddedQueryRunner build()
        {
            return new EmbeddedQueryRunner(
                    catalog,
                    schema,
                    timeZoneKey,
                    taskConcurrency,
                    taskMaxWriterCount,
                    expressionCacheSize,
                    nodeVersion,
                    extraPlugins,
                    catalogs,
                    installIceberg,
                    installMemory,
                    installTpcds);
        }

        private static NodeVersion detectNodeVersion()
        {
            String version = EmbeddedQueryRunner.class.getPackage().getImplementationVersion();
            if (version == null || version.isBlank()) {
                version = PlanTester.class.getPackage().getImplementationVersion();
            }
            if (version == null || version.isBlank()) {
                version = System.getProperty("trino.version", "485-SNAPSHOT");
            }
            return new NodeVersion(version);
        }
    }
}
