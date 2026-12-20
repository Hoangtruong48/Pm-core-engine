package com.pm.core.repository.impl;

import com.pm.core.repository.CounterGroupSqlRegistry;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Map;

@Repository
public class CounterGroupSqlRegistryImpl implements CounterGroupSqlRegistry {

    private record CounterGroupSpec(int counterGroupId, String tableName, String upsertSql) {
    }

    private static final String UPSERT_GROUP_1 = """
            INSERT INTO pm_kpi_group_1 (cell_id, rop_time, c1, c2, c3, c4, c5)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (cell_id, rop_time) DO UPDATE SET
                c1 = EXCLUDED.c1,
                c2 = EXCLUDED.c2,
                c3 = EXCLUDED.c3,
                c4 = EXCLUDED.c4,
                c5 = EXCLUDED.c5""";

    private static final String UPSERT_GROUP_2 = """
            INSERT INTO pm_kpi_group_2 (cell_id, rop_time, c1, c2, c3, c4, c5)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (cell_id, rop_time) DO UPDATE SET
                c1 = EXCLUDED.c1,
                c2 = EXCLUDED.c2,
                c3 = EXCLUDED.c3,
                c4 = EXCLUDED.c4,
                c5 = EXCLUDED.c5""";

    private final Map<Integer, CounterGroupSpec> specs;
    private final List<String> allParentTables;

    public CounterGroupSqlRegistryImpl() {
        CounterGroupSpec g1 = new CounterGroupSpec(1, "pm_kpi_group_1", UPSERT_GROUP_1);
        CounterGroupSpec g2 = new CounterGroupSpec(2, "pm_kpi_group_2", UPSERT_GROUP_2);
        this.specs = Map.of(1, g1, 2, g2);
        this.allParentTables = List.of(g1.tableName(), g2.tableName());
    }

    @Override
    public String getUpsertSql(int counterGroupId) {
        CounterGroupSpec spec = specs.get(counterGroupId);
        if (spec == null) {
            throw new IllegalArgumentException("Unsupported counter_group_id: " + counterGroupId);
        }
        return spec.upsertSql();
    }

    @Override
    public String getTableName(int counterGroupId) {
        CounterGroupSpec spec = specs.get(counterGroupId);
        if (spec == null) {
            throw new IllegalArgumentException("Unsupported counter_group_id: " + counterGroupId);
        }
        return spec.tableName();
    }

    @Override
    public List<String> getAllParentTableNames() {
        return allParentTables;
    }
}
