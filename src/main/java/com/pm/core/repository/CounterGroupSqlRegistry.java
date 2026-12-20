package com.pm.core.repository;

public interface CounterGroupSqlRegistry extends KpiParentTableProvider {

    String getUpsertSql(int counterGroupId);

    String getTableName(int counterGroupId);
}
