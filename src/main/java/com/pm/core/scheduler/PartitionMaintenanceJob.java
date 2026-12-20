package com.pm.core.scheduler;

import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.repository.KpiParentTableProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.SchedulingConfigurer;
import org.springframework.scheduling.config.ScheduledTaskRegistrar;
import org.springframework.scheduling.support.CronTrigger;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

@Component
public class PartitionMaintenanceJob implements SchedulingConfigurer {

    private static final Logger log = LoggerFactory.getLogger(PartitionMaintenanceJob.class);
    private static final DateTimeFormatter DATE_SUFFIX_FMT = DateTimeFormatter.BASIC_ISO_DATE;
    private static final Pattern SAFE_IDENTIFIER = Pattern.compile("^[a-z0-9_]+$");
    private static final List<String> DEFAULT_PARENT_TABLES = List.of("pm_kpi_group_1", "pm_kpi_group_2");

    private static final String FIND_CHILD_PARTITIONS_SQL = """
            SELECT c.relname
            FROM pg_inherits i
            JOIN pg_class p ON p.oid = i.inhparent
            JOIN pg_namespace n ON n.oid = p.relnamespace
            JOIN pg_class c ON c.oid = i.inhrelid
            WHERE n.nspname = current_schema()
              AND p.relname = ?
            """;

    private final JdbcTemplate jdbcTemplate;
    private final PmEngineProperties properties;
    private final ObjectProvider<KpiParentTableProvider> parentTableProvider;

    public PartitionMaintenanceJob(
            JdbcTemplate jdbcTemplate,
            PmEngineProperties properties,
            ObjectProvider<KpiParentTableProvider> parentTableProvider
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.properties = properties;
        this.parentTableProvider = parentTableProvider;
    }

    @Override
    public void configureTasks(ScheduledTaskRegistrar taskRegistrar) {
        String cron = properties.partition().maintenanceCron();
        taskRegistrar.addTriggerTask(this::runScheduledMaintenance, new CronTrigger(cron, ZoneOffset.UTC));
    }

    private void runScheduledMaintenance() {
        try {
            maintainPartitions();
        } catch (Exception ex) {
            log.error("Scheduled UTC partition maintenance failed", ex);
        }
    }

    public void maintainPartitions() {
        maintainPartitions(LocalDate.now(ZoneOffset.UTC));
    }

    public void maintainPartitions(LocalDate todayUtc) {
        List<String> parentTables = resolveParentTables();
        int preCreateDays = properties.partition().preCreateDays();
        int retentionDays = properties.partition().retentionDays();

        log.info(
                "Running UTC partition maintenance for date={}, tables={}, preCreateDays={}, retentionDays={}",
                todayUtc, parentTables, preCreateDays, retentionDays
        );

        LocalDate createStart = todayUtc.minusDays(1);
        LocalDate createEnd = todayUtc.plusDays(preCreateDays);
        LocalDate cutoffDate = todayUtc.minusDays(retentionDays);

        for (String parentTable : parentTables) {
            validateIdentifier(parentTable);
            ensurePartitionsInRange(parentTable, createStart, createEnd);
            dropExpiredPartitions(parentTable, cutoffDate);
        }
    }

    private void ensurePartitionsInRange(String parentTable, LocalDate fromDate, LocalDate toDateInclusive) {
        for (LocalDate d = fromDate; !d.isAfter(toDateInclusive); d = d.plusDays(1)) {
            String partitionName = buildPartitionTableName(parentTable, d);
            UtcDayBounds bounds = computeUtcDayBounds(d);
            String ddl = String.format(
                    "CREATE TABLE IF NOT EXISTS %s PARTITION OF %s FOR VALUES FROM (%d) TO (%d)",
                    partitionName, parentTable, bounds.startEpoch(), bounds.endEpoch()
            );
            jdbcTemplate.execute(ddl);
            log.debug("Ensured partition {} [{}, {})", partitionName, bounds.startEpoch(), bounds.endEpoch());
        }
    }

    private void dropExpiredPartitions(String parentTable, LocalDate cutoffDate) {
        List<String> existingChildren = jdbcTemplate.queryForList(FIND_CHILD_PARTITIONS_SQL, String.class, parentTable);
        for (String childTable : existingChildren) {
            Optional<LocalDate> maybeDate = parsePartitionDate(parentTable, childTable);
            if (maybeDate.isPresent() && maybeDate.get().isBefore(cutoffDate)) {
                validateIdentifier(childTable);
                String dropSql = "DROP TABLE IF EXISTS " + childTable;
                jdbcTemplate.execute(dropSql);
                log.info("Dropped expired partition {} (date={} < cutoff={})", childTable, maybeDate.get(), cutoffDate);
            }
        }
    }

    private List<String> resolveParentTables() {
        KpiParentTableProvider provider = parentTableProvider.getIfAvailable();
        return provider != null ? provider.getAllParentTableNames() : DEFAULT_PARENT_TABLES;
    }

    public static String buildPartitionTableName(String parentTable, LocalDate utcDate) {
        validateIdentifier(parentTable);
        String name = parentTable + "_" + DATE_SUFFIX_FMT.format(utcDate);
        validateIdentifier(name);
        return name;
    }

    public static UtcDayBounds computeUtcDayBounds(LocalDate utcDate) {
        long start = utcDate.atStartOfDay(ZoneOffset.UTC).toEpochSecond();
        long end = utcDate.plusDays(1).atStartOfDay(ZoneOffset.UTC).toEpochSecond();
        return new UtcDayBounds(start, end);
    }

    public static Optional<LocalDate> parsePartitionDate(String parentTable, String childTable) {
        String prefix = parentTable + "_";
        if (childTable == null || !childTable.startsWith(prefix)) {
            return Optional.empty();
        }
        String suffix = childTable.substring(prefix.length());
        if (suffix.length() != 8) {
            return Optional.empty();
        }
        try {
            return Optional.of(LocalDate.parse(suffix, DATE_SUFFIX_FMT));
        } catch (DateTimeParseException ex) {
            return Optional.empty();
        }
    }

    private static void validateIdentifier(String identifier) {
        if (identifier == null || !SAFE_IDENTIFIER.matcher(identifier).matches()) {
            throw new IllegalArgumentException("Unsafe SQL identifier: " + identifier);
        }
    }

    public record UtcDayBounds(long startEpoch, long endEpoch) {
    }
}
