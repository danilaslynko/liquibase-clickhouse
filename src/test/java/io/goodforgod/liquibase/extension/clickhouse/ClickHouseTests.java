package io.goodforgod.liquibase.extension.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import liquibase.Liquibase;
import liquibase.database.Database;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import liquibase.sql.Sql;
import liquibase.sqlgenerator.SqlGeneratorFactory;
import liquibase.statement.SqlStatement;
import liquibase.statement.core.CreateDatabaseChangeLogLockTableStatement;
import liquibase.statement.core.InitializeDatabaseChangeLogLockTableStatement;
import liquibase.resource.ResourceAccessor;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.RepetitionInfo;
import org.junit.jupiter.api.Test;
import org.testcontainers.clickhouse.ClickHouseContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.shaded.org.apache.commons.io.output.NullWriter;

@Testcontainers
public class ClickHouseTests {

    @Container
    private static ClickHouseContainer clickHouseContainer = new ClickHouseContainer("clickhouse/clickhouse-server:25.8-alpine");

    @Test
    void canInitializeLiquibaseSchema() {
        runLiquibase("empty-changelog.xml", (liquibase, database) -> liquibase.update(""));
    }

    @Test
    void canExecuteChangelog() {
        runLiquibase(
                "changelog.xml",
                (liquibase, database) -> {
                    liquibase.update("");
                    liquibase.update(""); // Test that successive updates are working
                });
    }

    @Test
    void canRollbackChangelog() {
        runLiquibase(
                "changelog.xml",
                (liquibase, database) -> {
                    liquibase.update("");
                    liquibase.rollback(2, "");
                });
    }

    @Test
    void canTagDatabase() {
        runLiquibase(
                "changelog.xml",
                (liquibase, database) -> {
                    liquibase.update("");
                    liquibase.tag("testTag");
                });
    }

    @Test
    void canValidate() {
        runLiquibase("changelog.xml", (liquibase, database) -> liquibase.validate());
    }

    @Test
    void canListLocks() {
        runLiquibase("changelog.xml", (liquibase, database) -> liquibase.listLocks());
    }

    @Test
    void canSyncChangelog() {
        runLiquibase("changelog.xml", (liquibase, database) -> liquibase.changeLogSync(""));
    }

    @Test
    void canForceReleaseLocks() {
        runLiquibase("changelog.xml", (liquibase, database) -> liquibase.forceReleaseLocks());
    }

    @Test
    void canReportStatus() {
        runLiquibase("changelog.xml",
                (liquibase, database) -> liquibase.reportStatus(true, "", new NullWriter()));
    }

    @Test
    void canMarkChangeSetRan() {
        runLiquibase("changelog.xml", (liquibase, database) -> liquibase.markNextChangeSetRan(""));
    }

    /**
     * Liquibase creates and initializes the lock table before it takes the lock, so concurrent first runs execute the
     * initialization at the same time. The statements are run over separate connections: several Liquibase instances
     * in one JVM share global state and do not reproduce separate processes.
     */
    @RepeatedTest(10)
    void concurrentLockTableInitializationLeavesSingleRow(RepetitionInfo repetition) throws Exception {
        String db = createDatabase("concurrent_init_" + repetition.getCurrentRepetition());
        List<String> create = generate(db, new CreateDatabaseChangeLogLockTableStatement());
        List<String> initialize = generate(db, new InitializeDatabaseChangeLogLockTableStatement());
        int runs = 6;
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(runs);
        try {
            List<Future<?>> results = new ArrayList<>();
            for (int i = 0; i < runs; i++) {
                results.add(executor.submit(() -> {
                    try (Connection connection = clickHouseContainer.createConnection("");
                         Statement statement = connection.createStatement()) {
                        start.await();
                        for (String sql : create) {
                            statement.execute(sql);
                        }
                        for (String sql : initialize) {
                            statement.execute(sql);
                        }
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> result : results) {
                result.get();
            }
        } finally {
            executor.shutdownNow();
        }
        assertEquals(1, count(db + ".DATABASECHANGELOGLOCK"));
    }

    private List<String> generate(String db, SqlStatement statement) throws Exception {
        String url = clickHouseContainer.getJdbcUrl().replaceFirst("/[^/?]*(\\?|$)", "/" + db + "$1");
        try (Connection connection = DriverManager.getConnection(url, clickHouseContainer.getUsername(),
                clickHouseContainer.getPassword())) {
            Database database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            List<String> sql = new ArrayList<>();
            for (Sql generated : SqlGeneratorFactory.getInstance().generateSql(statement, database)) {
                sql.add(generated.toSql());
            }
            return sql;
        }
    }

    @Test
    void initializesEmptyLockTableOfEarlierVersions() throws Exception {
        String db = createDatabase("lock_table_of_earlier_versions");
        execute("CREATE TABLE " + db + ".DATABASECHANGELOGLOCK (ID Int64, LOCKED UInt8, "
                + "LOCKGRANTED Nullable(DateTime64), LOCKEDBY Nullable(String)) ENGINE MergeTree() ORDER BY ID");
        runLiquibase(db, "changelog.xml", (liquibase, database) -> liquibase.update(""));
        assertEquals(1, count(db + ".DATABASECHANGELOGLOCK"));
    }

    private String createDatabase(String name) throws Exception {
        execute("DROP DATABASE IF EXISTS " + name + " SYNC");
        execute("CREATE DATABASE " + name);
        return name;
    }

    private void execute(String sql) throws Exception {
        try (Connection connection = clickHouseContainer.createConnection(""); Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private long count(String table) throws Exception {
        try (Connection connection = clickHouseContainer.createConnection("");
             Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery("SELECT count() FROM " + table)) {
            resultSet.next();
            return resultSet.getLong(1);
        }
    }

    private void runLiquibase(String db, String changelog, ThrowingBiConsumer<Liquibase, Database> liquibaseAction) {
        String url = clickHouseContainer.getJdbcUrl().replaceFirst("/[^/?]*(\\?|$)", "/" + db + "$1");
        try (Connection connection = DriverManager.getConnection(url, clickHouseContainer.getUsername(),
                clickHouseContainer.getPassword())) {
            Database database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            liquibaseAction.accept(new Liquibase(changelog, new ClassLoaderResourceAccessor(), database), database);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private void runLiquibase(String changelog, ThrowingBiConsumer<Liquibase, Database> liquibaseAction) {
        try (Connection connection = clickHouseContainer.createConnection("")) {
            JdbcConnection jdbcConnection = new JdbcConnection(connection);
            DatabaseFactory dbFactory = DatabaseFactory.getInstance();
            ResourceAccessor resourceAccessor = new ClassLoaderResourceAccessor();
            Database database = dbFactory.findCorrectDatabaseImplementation(jdbcConnection);
            Liquibase liquibase = new Liquibase(changelog, resourceAccessor, database);
            liquibaseAction.accept(liquibase, database);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private void runConnection(ConnectionConsumer<Connection> connectionConsumer) {
        try (Connection connection = clickHouseContainer.createConnection("")) {
            connectionConsumer.accept(connection);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @FunctionalInterface
    private interface ConnectionConsumer<T> {

        void accept(T value) throws Exception;
    }

    @FunctionalInterface
    private interface ThrowingBiConsumer<T1, T2> {

        void accept(T1 t1, T2 t2) throws java.lang.Exception;
    }
}
