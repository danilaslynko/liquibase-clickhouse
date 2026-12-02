package io.goodforgod.liquibase.extension.clickhouse.sqlgenerator;

import io.goodforgod.liquibase.extension.clickhouse.database.ClickHouseDatabase;
import io.goodforgod.liquibase.extension.clickhouse.params.ClusterConfig;
import io.goodforgod.liquibase.extension.clickhouse.params.ParamsLoader;
import liquibase.database.Database;
import liquibase.sql.Sql;
import liquibase.sqlgenerator.SqlGeneratorChain;
import liquibase.sqlgenerator.core.InitializeDatabaseChangeLogLockTableGenerator;
import liquibase.statement.core.InitializeDatabaseChangeLogLockTableStatement;

public class InitializeDatabaseChangeLogLockClickHouse extends InitializeDatabaseChangeLogLockTableGenerator {

    @Override
    public int getPriority() {
        return PRIORITY_DATABASE;
    }

    @Override
    public boolean supports(
                            InitializeDatabaseChangeLogLockTableStatement statement,
                            Database database) {
        return database instanceof ClickHouseDatabase;
    }

    @Override
    public Sql[] generateSql(InitializeDatabaseChangeLogLockTableStatement statement,
                             Database database,
                             SqlGeneratorChain sqlGeneratorChain) {
        ClusterConfig properties = ParamsLoader.getLiquibaseClickhouseProperties();
        String table = String.format("`%s`.`%s`",
                database.getDefaultSchemaName(), database.getDatabaseChangeLogLockTableName());
        // Insert only into an empty table: identical blocks of concurrent runs are deduplicated into a single row,
        // whereas DELETE + INSERT of every run would leave one row per run
        String initLockQuery = String.format(
                "INSERT INTO %s (ID, LOCKED) SETTINGS insert_deduplicate = 1 "
                        + "SELECT 1, 0 WHERE (SELECT count() FROM %s) = 0",
                table, table);
        if (properties != null && properties.isClusterConfigured()) {
            return SqlGeneratorUtil.generateSql(database, initLockQuery);
        }
        // lock tables created by earlier versions have no deduplication window
        String deduplicationQuery = String.format("ALTER TABLE %s MODIFY SETTING %s",
                table, SqlGeneratorUtil.LOCK_TABLE_DEDUPLICATION);
        return SqlGeneratorUtil.generateSql(database, deduplicationQuery, initLockQuery);
    }
}
