package com.pm.core.service.impl;

import com.pm.core.common.exception.PmParseException;
import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.dto.response.VerificationResult;
import com.pm.core.dto.response.VerificationSummaryResponse;
import com.pm.core.engine.parser.Stax3gppParser;
import com.pm.core.engine.sftp.SftpMoveService;
import com.pm.core.engine.state.EngineQueues;
import com.pm.core.engine.state.TaskCompletionTracker;
import com.pm.core.engine.state.impl.TaskCompletionTrackerImpl;
import com.pm.core.engine.writer.BatchStatusUpdater;
import com.pm.core.engine.writer.KafkaWriteService;
import com.pm.core.engine.writer.PostgresBatchProcessor;
import com.pm.core.engine.writer.PostgresWorker;
import com.pm.core.model.entity.KpiRecord;
import com.pm.core.model.entity.PmTask;
import com.pm.core.model.enums.TaskStatus;
import com.pm.core.model.payload.StatusUpdateEvent;
import com.pm.core.repository.CounterGroupSqlRegistry;
import com.pm.core.repository.KpiParentTableProvider;
import com.pm.core.scheduler.PartitionMaintenanceJob;
import com.pm.core.service.MockXml3gppGenerator;
import com.pm.core.service.VerificationService;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.zip.GZIPOutputStream;

@Service
public class VerificationServiceImpl implements VerificationService {

    private final Stax3gppParser stax3gppParser;
    private final MockXml3gppGenerator mockXml3gppGenerator;
    private final CounterGroupSqlRegistry counterGroupSqlRegistry;

    public VerificationServiceImpl(
            Stax3gppParser stax3gppParser,
            MockXml3gppGenerator mockXml3gppGenerator,
            CounterGroupSqlRegistry counterGroupSqlRegistry
    ) {
        this.stax3gppParser = stax3gppParser;
        this.mockXml3gppGenerator = mockXml3gppGenerator;
        this.counterGroupSqlRegistry = counterGroupSqlRegistry;
    }

    @Override
    public VerificationResult verifyParser() {
        return runCase("parser", details -> {
            PmTask task = sampleTask(101L);

            // 1. GZIP file with 1,000 records (500 group 1 + 500 group 2)
            byte[] xmlBytesFull = buildSample3gppXml(1000, false).getBytes(StandardCharsets.UTF_8);
            byte[] gzipBytes = gzip(xmlBytesFull);
            check(Stax3gppParser.isGzip(gzipBytes), "Expected GZIP magic bytes to be detected as true");
            check(!Stax3gppParser.isGzip(xmlBytesFull), "Expected plain XML bytes not to be detected as GZIP");

            List<KpiRecord> gzRecords = stax3gppParser.parse(task, gzipBytes);
            check(gzRecords.size() == 1000, "Expected 1000 records from .xml.gz, got " + gzRecords.size());
            KpiRecord first = gzRecords.get(0);
            check(first.taskId() == 101L && "STATION_001".equals(first.stationId()), "Mismatch taskId/stationId on first record");
            check(first.counterGroupId() == 1 && first.cellId() == 1001 && first.ropTime() == 1797667500L, "Mismatch group/cell/ropTime on first record");
            check(first.c1() == 100 && first.c2() == 200 && first.c3() == 300 && first.c4() == 40 && first.c5() == 50, "Mismatch counter values on first record");

            KpiRecord last = gzRecords.get(999);
            check(last.counterGroupId() == 2 && last.cellId() == 2500 && last.ropTime() == 1797667500L, "Mismatch group/cell/ropTime on last record");
            check(last.c1() == 1099 && last.c4() == (short) (40 + (999 % 100)) && last.c5() == (short) (50 + (999 % 100)), "Mismatch counters on last record");

            // 2. Plain XML with 1,000 records & missing / NIL counters defaulting to -1
            byte[] xmlBytesMissing = buildSample3gppXml(1000, true).getBytes(StandardCharsets.UTF_8);
            List<KpiRecord> plainRecords = stax3gppParser.parse(task, xmlBytesMissing);
            check(plainRecords.size() == 1000, "Expected 1000 records from plain .xml, got " + plainRecords.size());
            KpiRecord missingRec = plainRecords.get(0);
            check(missingRec.c1() == 100 && missingRec.c2() == 200 && missingRec.c3() == -1
                    && missingRec.c4() == (short) -1 && missingRec.c5() == (short) -1,
                    "Missing/NIL counters did not default to -1");
            KpiRecord fullRec = plainRecords.get(1);
            check(fullRec.c3() == 301 && fullRec.c4() == 41 && fullRec.c5() == 51, "Non-missing counters parsed incorrectly");

            // 3. Full 3GPP Distinguished Name Cell extraction
            String fullDnXml = """
                    <?xml version="1.0" encoding="UTF-8"?>
                    <measCollecFile xmlns="http://www.3gpp.org/ftp/specs/archive/32_series/32.435#measCollec">
                      <measData>
                        <measInfo measInfoId="2">
                          <granPeriod duration="PT300S" endTime="2026-12-19T08:05:00Z"/>
                          <measType p="1">c1</measType>
                          <measType p="5">c5</measType>
                          <measValue measObjLdn="SubNetwork=1,ManagedElement=gNB_01,Cell=9009">
                            <r p="1">777</r>
                          </measValue>
                        </measInfo>
                      </measData>
                    </measCollecFile>
                    """;
            List<KpiRecord> dnRecords = stax3gppParser.parse(task, fullDnXml.getBytes(StandardCharsets.UTF_8));
            check(dnRecords.size() == 1 && dnRecords.get(0).cellId() == 9009 && dnRecords.get(0).c1() == 777
                    && dnRecords.get(0).c2() == -1 && dnRecords.get(0).c3() == -1
                    && dnRecords.get(0).c4() == -1 && dnRecords.get(0).c5() == -1,
                    "Full DN Cell extraction or missing counter default failed");

            // 4. Empty byte array and XML with 0 <measValue>
            check(stax3gppParser.parse(task, new byte[0]).isEmpty(), "Empty bytes must return 0 records");
            String emptyMeasXml = """
                    <?xml version="1.0" encoding="UTF-8"?>
                    <measCollecFile xmlns="http://www.3gpp.org/ftp/specs/archive/32_series/32.435#measCollec">
                      <measData><measInfo measInfoId="1"><granPeriod duration="PT300S" endTime="2026-12-19T08:05:00Z"/></measInfo></measData>
                    </measCollecFile>
                    """;
            check(stax3gppParser.parse(task, emptyMeasXml.getBytes(StandardCharsets.UTF_8)).isEmpty(), "Empty measInfo must return 0 records");

            // 5. Malformed XML & corrupt GZIP must throw PmParseException
            expectThrows(PmParseException.class,
                    () -> stax3gppParser.parse(task, "<measCollecFile><measData><measInfo".getBytes(StandardCharsets.UTF_8)),
                    "Malformed XML did not throw PmParseException");
            expectThrows(PmParseException.class,
                    () -> stax3gppParser.parse(task, new byte[]{(byte) 0x1F, (byte) 0x8B, 0x08, 0x00, 0x12, 0x34}),
                    "Corrupt GZIP did not throw PmParseException");

            // 6. Round-trip with MockXml3gppGenerator (gzip=true & gzip=false, 1000 records each)
            Instant ropUtc = Instant.parse("2026-12-19T08:05:00Z");
            byte[] genGz = mockXml3gppGenerator.generate("STATION_001", 1, 1000, true, ropUtc);
            byte[] genPlain = mockXml3gppGenerator.generate("STATION_001", 1, 1000, false, ropUtc);
            List<KpiRecord> genGzRecs = stax3gppParser.parse(task, genGz);
            List<KpiRecord> genPlainRecs = stax3gppParser.parse(task, genPlain);
            verifyRoundTrip(genGzRecs, ropUtc.getEpochSecond());
            verifyRoundTrip(genPlainRecs, ropUtc.getEpochSecond());

            details.put("gzipParsedCount", gzRecords.size());
            details.put("plainXmlParsedCount", plainRecords.size());
            details.put("missingCounterDefaultVerified", true);
            details.put("emptyAndCorruptHandled", true);
            details.put("mockGeneratorRoundTripCount", genGzRecs.size());
        });
    }

    @Override
    public VerificationResult verifyTracker() {
        return runCase("tracker", details -> {
            // Scenario A: 5 concurrent worker threads completing 20 batches (1,000 records) for 1 taskId
            PmEngineProperties props = isolatedProperties();
            EngineQueues queuesA = new EngineQueues(props);
            AtomicInteger moveCountA = new AtomicInteger(0);
            List<StatusUpdateEvent> eventsA = new CopyOnWriteArrayList<>();
            CountDownLatch doneEventA = new CountDownLatch(1);

            SftpMoveService stubMoveA = new SftpMoveService(null, props) {
                @Override
                public void moveToDone(PmTask task) {
                    moveCountA.incrementAndGet();
                }
            };
            BatchStatusUpdater stubUpdaterA = new BatchStatusUpdater(queuesA, null, null, null, props) {
                @Override
                public void enqueue(StatusUpdateEvent event) {
                    eventsA.add(event);
                    doneEventA.countDown();
                }
            };

            TaskCompletionTracker trackerA = new TaskCompletionTrackerImpl(queuesA, stubMoveA, stubUpdaterA, props);
            trackerA.startMoveWorkers();
            ExecutorService poolA = Executors.newFixedThreadPool(5);
            try {
                PmTask task = sampleTask(1001L);
                trackerA.registerTask(task, 1000);

                CountDownLatch startGate = new CountDownLatch(1);
                CountDownLatch workerDone = new CountDownLatch(20);
                for (int b = 0; b < 20; b++) {
                    poolA.submit(() -> {
                        try {
                            startGate.await();
                            trackerA.onRecordsCompleted(task.id(), 50);
                        } catch (InterruptedException ex) {
                            Thread.currentThread().interrupt();
                        } finally {
                            workerDone.countDown();
                        }
                    });
                }
                startGate.countDown();
                check(workerDone.await(5, TimeUnit.SECONDS), "5-thread completion scenario timed out");
                check(doneEventA.await(5, TimeUnit.SECONDS), "Expected SUCCESS callback within 5s");

                check(moveCountA.get() == 1, "Expected moveToDone exactly once, got " + moveCountA.get());
                check(eventsA.size() == 1 && eventsA.get(0).success() && eventsA.get(0).taskId() == 1001L
                        && "COMPLETED".equals(eventsA.get(0).stepName()),
                        "Expected single COMPLETED SUCCESS event, got " + eventsA);
                check(trackerA.getActiveTaskCount() == 0, "Expected 0 active tasks after completion (memory leak check)");
            } finally {
                poolA.shutdownNow();
                trackerA.drainMoveWorkersAndAwait(Duration.ofSeconds(3));
            }

            // Scenario B: 5 tasks in mixed batches across 5 concurrent threads with POSTGRES_WRITE + KAFKA_WRITE failures
            EngineQueues queuesB = new EngineQueues(props);
            AtomicInteger moveCountB = new AtomicInteger(0);
            List<StatusUpdateEvent> eventsB = new CopyOnWriteArrayList<>();

            SftpMoveService stubMoveB = new SftpMoveService(null, props) {
                @Override
                public void moveToDone(PmTask task) {
                    moveCountB.incrementAndGet();
                }
            };
            BatchStatusUpdater stubUpdaterB = new BatchStatusUpdater(queuesB, null, null, null, props) {
                @Override
                public void enqueue(StatusUpdateEvent event) {
                    eventsB.add(event);
                }
            };

            TaskCompletionTracker trackerB = new TaskCompletionTrackerImpl(queuesB, stubMoveB, stubUpdaterB, props);
            trackerB.startMoveWorkers();
            ExecutorService poolB = Executors.newFixedThreadPool(5);
            try {
                List<PmTask> tasks = new ArrayList<>();
                for (long id = 1; id <= 5; id++) {
                    PmTask t = sampleTask(id);
                    tasks.add(t);
                    trackerB.registerTask(t, 1000);
                }

                CountDownLatch startGate = new CountDownLatch(1);
                CountDownLatch workerDone = new CountDownLatch(10);
                for (int b = 0; b < 8; b++) {
                    poolB.submit(() -> {
                        try {
                            startGate.await();
                            for (PmTask t : tasks) {
                                trackerB.onRecordsCompleted(t.id(), 100);
                            }
                        } catch (InterruptedException ex) {
                            Thread.currentThread().interrupt();
                        } finally {
                            workerDone.countDown();
                        }
                    });
                }
                poolB.submit(() -> {
                    try {
                        startGate.await();
                        for (PmTask t : tasks) {
                            trackerB.onTaskFailed(t.id(), "POSTGRES_WRITE", "Simulated DB failure");
                        }
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    } finally {
                        workerDone.countDown();
                    }
                });
                poolB.submit(() -> {
                    try {
                        startGate.await();
                        for (PmTask t : tasks) {
                            trackerB.onTaskFailed(t.id(), "KAFKA_WRITE", "Simulated Kafka failure");
                        }
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    } finally {
                        workerDone.countDown();
                    }
                });

                startGate.countDown();
                check(workerDone.await(5, TimeUnit.SECONDS), "Mixed-batch failure scenario timed out");
                trackerB.drainMoveWorkersAndAwait(Duration.ofSeconds(2));

                check(moveCountB.get() == 0, "Failed mixed-batch tasks must NEVER trigger SFTP move, got " + moveCountB.get());
                check(eventsB.size() == 5, "Expected exactly 5 failure events (no duplicates), got " + eventsB.size());
                Set<Long> failedIds = eventsB.stream().map(StatusUpdateEvent::taskId).collect(Collectors.toSet());
                check(failedIds.equals(Set.of(1L, 2L, 3L, 4L, 5L)), "Expected all 5 taskIds to be marked failed");
                check(eventsB.stream().noneMatch(StatusUpdateEvent::success), "No failed task may be marked SUCCESS");
                check(trackerB.getActiveTaskCount() == 0, "Expected 0 active tasks after failure eviction");
            } finally {
                poolB.shutdownNow();
                trackerB.drainMoveWorkersAndAwait(Duration.ofSeconds(2));
            }

            // Scenario C: Empty file success + SFTP move error + Stale eviction
            EngineQueues queuesC = new EngineQueues(props);
            AtomicInteger moveCallsC = new AtomicInteger(0);
            List<StatusUpdateEvent> eventsC = new CopyOnWriteArrayList<>();
            CountDownLatch eventsReadyC = new CountDownLatch(2);

            SftpMoveService stubMoveC = new SftpMoveService(null, props) {
                @Override
                public void moveToDone(PmTask task) throws Exception {
                    moveCallsC.incrementAndGet();
                    if (task.id() == 2002L) {
                        throw new RuntimeException("Simulated SFTP connection drop");
                    }
                }
            };
            BatchStatusUpdater stubUpdaterC = new BatchStatusUpdater(queuesC, null, null, null, props) {
                @Override
                public void enqueue(StatusUpdateEvent event) {
                    eventsC.add(event);
                    eventsReadyC.countDown();
                }
            };

            TaskCompletionTracker trackerC = new TaskCompletionTrackerImpl(queuesC, stubMoveC, stubUpdaterC, props);
            trackerC.startMoveWorkers();
            try {
                trackerC.onEmptyTask(sampleTask(2001L));
                PmTask moveFailTask = sampleTask(2002L);
                trackerC.registerTask(moveFailTask, 10);
                trackerC.onRecordsCompleted(moveFailTask.id(), 10);

                check(eventsReadyC.await(5, TimeUnit.SECONDS), "Empty/move-fail events timed out");
                check(moveCallsC.get() == 2, "Expected 2 moveToDone calls in Scenario C");
                boolean emptyOk = eventsC.stream().anyMatch(e -> e.taskId() == 2001L && e.success());
                boolean moveFailed = eventsC.stream().anyMatch(e -> e.taskId() == 2002L && !e.success() && "SFTP_MOVE".equals(e.stepName()));
                check(emptyOk, "Empty file did not complete with SUCCESS");
                check(moveFailed, "SFTP move error did not emit SFTP_MOVE failure event");

                trackerC.registerTask(sampleTask(3001L), 100);
                long now = System.currentTimeMillis();
                check(trackerC.evictStaleTasks(270_000L, now + 60_000L) == 0, "Fresh task should not be evicted");
                check(trackerC.evictStaleTasks(270_000L, now + 300_000L) == 1, "Stale task should be evicted");
                check(trackerC.getActiveTaskCount() == 0, "Expected 0 active tasks after stale eviction");
            } finally {
                trackerC.drainMoveWorkersAndAwait(Duration.ofSeconds(3));
            }

            details.put("concurrent5ThreadsSuccessOnce", true);
            details.put("mixedBatchFailureZeroSuccessZeroMove", true);
            details.put("emptyFileAndSftpMoveErrorVerified", true);
            details.put("staleEvictionVerified", true);
        });
    }

    @Override
    public VerificationResult verifyPkSort() {
        return runCase("pk-sort", details -> {
            List<KpiRecord> raw = new ArrayList<>(5000);
            Random rnd = new Random(20261219L);
            long baseRopTime = 1797667500L;
            for (int i = 0; i < 5000; i++) {
                int group = (i % 2) + 1;
                int cellId = 1 + rnd.nextInt(3000);
                long ropTime = baseRopTime + rnd.nextInt(12) * 300L;
                long taskId = 1L + (i % 20);
                raw.add(new KpiRecord(taskId, "ST_" + (i % 10), group, cellId, ropTime, i, i + 1, i + 2, (short) 1, (short) 2));
            }
            Collections.shuffle(raw, rnd);

            List<PostgresBatchProcessor.PreparedBatch> batches = PostgresBatchProcessor.prepareBatches(raw, 1000);
            check(!batches.isEmpty(), "Expected non-empty prepared batches");

            int totalOriginalCounted = 0;
            int totalDbRecords = 0;
            for (PostgresBatchProcessor.PreparedBatch batch : batches) {
                List<KpiRecord> recs = batch.dbRecords();
                check(recs.size() <= 1000, "Batch size exceeded 1000: " + recs.size());
                totalDbRecords += recs.size();
                totalOriginalCounted += batch.originalCountByTaskId().values().stream().mapToInt(Integer::intValue).sum();

                for (int i = 1; i < recs.size(); i++) {
                    KpiRecord prev = recs.get(i - 1);
                    KpiRecord curr = recs.get(i);
                    check(prev.counterGroupId() == batch.counterGroupId() && curr.counterGroupId() == batch.counterGroupId(),
                            "Mixed counterGroupId inside single batch");
                    int cmp = Integer.compare(prev.cellId(), curr.cellId());
                    if (cmp == 0) {
                        cmp = Long.compare(prev.ropTime(), curr.ropTime());
                    }
                    check(cmp < 0, "Records not strictly sorted & deduplicated by (cellId, ropTime) at index " + i);
                }
            }
            check(totalOriginalCounted == 5000, "Original task counts must sum to 5000, got " + totalOriginalCounted);

            KpiRecord older = new KpiRecord(101L, "ST1", 1, 1001, baseRopTime, 10, 20, 30, (short) 4, (short) 5);
            KpiRecord newer = new KpiRecord(102L, "ST1", 1, 1001, baseRopTime, 99, 88, 77, (short) 6, (short) 7);
            KpiRecord other = new KpiRecord(101L, "ST1", 1, 1002, baseRopTime, 1, 2, 3, (short) 1, (short) 1);

            List<PostgresBatchProcessor.PreparedBatch> dedupBatches =
                    PostgresBatchProcessor.prepareBatches(List.of(other, newer, older), 1000);
            check(dedupBatches.size() == 1, "Expected 1 dedup batch");
            PostgresBatchProcessor.PreparedBatch dbBatch = dedupBatches.get(0);
            check(dbBatch.dbRecords().size() == 2 && dbBatch.dbRecords().get(0).cellId() == 1001
                    && dbBatch.dbRecords().get(0).c1() == 99 && dbBatch.dbRecords().get(1).cellId() == 1002,
                    "Adjacent PK deduplication last-write-wins failed");
            check(Integer.valueOf(2).equals(dbBatch.originalCountByTaskId().get(101L))
                    && Integer.valueOf(1).equals(dbBatch.originalCountByTaskId().get(102L)),
                    "Original per-task counts lost during deduplication");

            details.put("inputRecords", 5000);
            details.put("preparedBatches", batches.size());
            details.put("dedupedDbRecords", totalDbRecords);
            details.put("originalTaskCountsSum", totalOriginalCounted);
            details.put("pkStrictAscendingAndDedupVerified", true);
        });
    }

    @Override
    public VerificationResult verifySqlRegistry() {
        return runCase("sql-registry", details -> {
            String sql1 = counterGroupSqlRegistry.getUpsertSql(1);
            String sql2 = counterGroupSqlRegistry.getUpsertSql(2);

            check(sql1.contains("INSERT INTO pm_kpi_group_1 (cell_id, rop_time, c1, c2, c3, c4, c5)"), "Group 1 INSERT mismatch");
            check(sql1.contains("ON CONFLICT (cell_id, rop_time) DO UPDATE SET"), "Group 1 ON CONFLICT missing");
            check(!sql1.endsWith(";"), "Group 1 SQL must not end with semicolon for reWriteBatchedInserts");
            check(!sql1.toUpperCase().contains("ON DUPLICATE KEY"), "Forbidden MySQL syntax in group 1 SQL");

            check(sql2.contains("INSERT INTO pm_kpi_group_2 (cell_id, rop_time, c1, c2, c3, c4, c5)"), "Group 2 INSERT mismatch");
            check(sql2.contains("ON CONFLICT (cell_id, rop_time) DO UPDATE SET"), "Group 2 ON CONFLICT missing");
            check(!sql2.endsWith(";"), "Group 2 SQL must not end with semicolon for reWriteBatchedInserts");

            check(List.of("pm_kpi_group_1", "pm_kpi_group_2").equals(counterGroupSqlRegistry.getAllParentTableNames()),
                    "Parent tables list mismatch");
            expectThrows(IllegalArgumentException.class,
                    () -> counterGroupSqlRegistry.getUpsertSql(99),
                    "Unsupported counterGroupId=99 did not throw IllegalArgumentException");

            details.put("parentTables", counterGroupSqlRegistry.getAllParentTableNames());
            details.put("reWriteBatchedInsertsCompatible", true);
            details.put("unsupportedGroupRejected", true);
        });
    }

    @Override
    public VerificationResult verifyPartitionJob() {
        return runCase("partition-job", details -> {
            LocalDate testDate = LocalDate.of(2026, 12, 19);
            PartitionMaintenanceJob.UtcDayBounds bounds = PartitionMaintenanceJob.computeUtcDayBounds(testDate);
            check(bounds.startEpoch() == 1797638400L && bounds.endEpoch() == 1797724800L
                    && bounds.endEpoch() - bounds.startEpoch() == 86400L,
                    "UTC day bounds mismatch: " + bounds);
            check("pm_kpi_group_1_20261219".equals(PartitionMaintenanceJob.buildPartitionTableName("pm_kpi_group_1", testDate)),
                    "Partition naming mismatch");

            List<String> executedSql = new ArrayList<>();
            JdbcTemplate stubJdbc = new JdbcTemplate() {
                @Override
                public void execute(String sql) throws DataAccessException {
                    executedSql.add(sql);
                }

                @Override
                @SuppressWarnings("unchecked")
                public <T> List<T> queryForList(String sql, Class<T> elementType, Object... args) throws DataAccessException {
                    String parentTable = args != null && args.length > 0 ? String.valueOf(args[0]) : "";
                    if ("pm_kpi_group_1".equals(parentTable)) {
                        return (List<T>) List.of(
                                "pm_kpi_group_1_20261210",
                                "pm_kpi_group_1_20261211",
                                "pm_kpi_group_1_20261212",
                                "pm_kpi_group_1_20261219"
                        );
                    }
                    return (List<T>) List.of("pm_kpi_group_2_20261209", "pm_kpi_group_2_20261219");
                }
            };

            PmEngineProperties props = new PmEngineProperties(
                    null, null, null,
                    new PmEngineProperties.PartitionProperties(3, 7, "0 5 0 * * *")
            );
            KpiParentTableProvider parentProvider = () -> List.of("pm_kpi_group_1", "pm_kpi_group_2");
            ObjectProvider<KpiParentTableProvider> provider = simpleProvider(() -> parentProvider);

            PartitionMaintenanceJob job = new PartitionMaintenanceJob(stubJdbc, props, provider);
            job.maintainPartitions(testDate);

            check(executedSql.size() == 13, "Expected 13 DDL statements (10 CREATE + 3 DROP), got " + executedSql.size());
            check(executedSql.contains("CREATE TABLE IF NOT EXISTS pm_kpi_group_1_20261219 PARTITION OF pm_kpi_group_1 FOR VALUES FROM (1797638400) TO (1797724800)"),
                    "Missing CREATE partition for 2026-12-19");
            check(executedSql.contains("CREATE TABLE IF NOT EXISTS pm_kpi_group_2_20261222 PARTITION OF pm_kpi_group_2 FOR VALUES FROM (1797897600) TO (1797984000)"),
                    "Missing pre-created +3d partition for 2026-12-22");
            check(executedSql.contains("DROP TABLE IF EXISTS pm_kpi_group_1_20261210")
                    && executedSql.contains("DROP TABLE IF EXISTS pm_kpi_group_1_20261211")
                    && executedSql.contains("DROP TABLE IF EXISTS pm_kpi_group_2_20261209"),
                    "Expired partitions were not dropped");
            check(!executedSql.contains("DROP TABLE IF EXISTS pm_kpi_group_1_20261212")
                    && !executedSql.contains("DROP TABLE IF EXISTS pm_kpi_group_1_20261219"),
                    "Non-expired partitions were erroneously dropped");

            details.put("utcStartEpoch", bounds.startEpoch());
            details.put("utcEndEpoch", bounds.endEpoch());
            details.put("totalDdlExecuted", executedSql.size());
            details.put("preCreateAndRetentionDropVerified", true);
        });
    }

    @Override
    public VerificationResult verifyPostgresFlow() {
        return runCase("postgres-flow", details -> {
            PmEngineProperties props = isolatedProperties(1);

            // Scenario 1: Strict execution order PostgresWrite -> KafkaWrite -> SftpMove -> Status SUCCESS
            List<String> timeline = new CopyOnWriteArrayList<>();
            CountDownLatch s1Done = new CountDownLatch(1);
            EngineQueues q1 = new EngineQueues(props);
            JdbcTemplate jdbc1 = new JdbcTemplate() {
                @Override
                public int[] batchUpdate(String sql, BatchPreparedStatementSetter pss) {
                    timeline.add("POSTGRES_WRITE");
                    return new int[pss.getBatchSize()];
                }
            };
            KafkaWriteService kafka1 = new KafkaWriteService(null, props) {
                @Override
                public void sendBatchAndAwait(List<KpiRecord> records) {
                    timeline.add("KAFKA_WRITE");
                }
            };
            SftpMoveService move1 = new SftpMoveService(null, props) {
                @Override
                public void moveToDone(PmTask task) {
                    timeline.add("SFTP_MOVE");
                }
            };
            BatchStatusUpdater updater1 = new BatchStatusUpdater(q1, null, null, null, props) {
                @Override
                public void enqueue(StatusUpdateEvent event) {
                    timeline.add(event.success() ? "STATUS_SUCCESS" : "STATUS_FAILED");
                    s1Done.countDown();
                }
            };
            TaskCompletionTracker tracker1 = new TaskCompletionTrackerImpl(q1, move1, updater1, props);
            PostgresWorker worker1 = new PostgresWorker(q1, jdbc1, counterGroupSqlRegistry, kafka1, tracker1, props);
            tracker1.startMoveWorkers();
            try {
                PmTask t = sampleTask(10L);
                tracker1.registerTask(t, 2);
                q1.dbQueue().put(new KpiRecord(10L, "ST1", 1, 1002, 1797667500L, 1, 2, 3, (short) 4, (short) 5));
                q1.dbQueue().put(new KpiRecord(10L, "ST1", 1, 1001, 1797667500L, 6, 7, 8, (short) 9, (short) 10));
                worker1.start();
                check(s1Done.await(5, TimeUnit.SECONDS), "Ordered flow timed out");
                check(List.of("POSTGRES_WRITE", "KAFKA_WRITE", "SFTP_MOVE", "STATUS_SUCCESS").equals(timeline),
                        "Execution order violated: " + timeline);
            } finally {
                worker1.drainAndAwait(Duration.ofSeconds(3));
                tracker1.drainMoveWorkersAndAwait(Duration.ofSeconds(3));
            }

            // Scenario 2: PostgresWrite failure -> KafkaWrite & SftpMove must NEVER be called
            AtomicInteger kafkaCalls2 = new AtomicInteger(0);
            AtomicInteger moveCalls2 = new AtomicInteger(0);
            List<StatusUpdateEvent> events2 = new CopyOnWriteArrayList<>();
            CountDownLatch s2Done = new CountDownLatch(1);
            EngineQueues q2 = new EngineQueues(props);
            JdbcTemplate jdbc2 = new JdbcTemplate() {
                @Override
                public int[] batchUpdate(String sql, BatchPreparedStatementSetter pss) {
                    throw new DataAccessResourceFailureException("Simulated DB down");
                }
            };
            KafkaWriteService kafka2 = new KafkaWriteService(null, props) {
                @Override
                public void sendBatchAndAwait(List<KpiRecord> records) {
                    kafkaCalls2.incrementAndGet();
                }
            };
            SftpMoveService move2 = new SftpMoveService(null, props) {
                @Override
                public void moveToDone(PmTask task) {
                    moveCalls2.incrementAndGet();
                }
            };
            BatchStatusUpdater updater2 = new BatchStatusUpdater(q2, null, null, null, props) {
                @Override
                public void enqueue(StatusUpdateEvent event) {
                    events2.add(event);
                    s2Done.countDown();
                }
            };
            TaskCompletionTracker tracker2 = new TaskCompletionTrackerImpl(q2, move2, updater2, props);
            PostgresWorker worker2 = new PostgresWorker(q2, jdbc2, counterGroupSqlRegistry, kafka2, tracker2, props);
            tracker2.startMoveWorkers();
            worker2.start();
            try {
                tracker2.registerTask(sampleTask(20L), 1);
                q2.dbQueue().put(new KpiRecord(20L, "ST1", 1, 1001, 1797667500L, 1, 2, 3, (short) 4, (short) 5));
                check(s2Done.await(5, TimeUnit.SECONDS), "Postgres failure flow timed out");
                check(kafkaCalls2.get() == 0, "KafkaWrite must NOT run when PostgresWrite fails");
                check(moveCalls2.get() == 0, "SftpMove must NOT run when PostgresWrite fails");
                check(events2.size() == 1 && !events2.get(0).success() && "POSTGRES_WRITE".equals(events2.get(0).stepName()),
                        "Expected POSTGRES_WRITE failure event");
                check(tracker2.getActiveTaskCount() == 0, "Active tasks not cleaned after PostgresWrite failure");
            } finally {
                worker2.drainAndAwait(Duration.ofSeconds(3));
                tracker2.drainMoveWorkersAndAwait(Duration.ofSeconds(3));
            }

            // Scenario 3: KafkaWrite failure in mixed batch -> all tasks fail, zero SftpMove
            AtomicInteger moveCalls3 = new AtomicInteger(0);
            List<StatusUpdateEvent> events3 = new CopyOnWriteArrayList<>();
            CountDownLatch s3Done = new CountDownLatch(2);
            EngineQueues q3 = new EngineQueues(props);
            JdbcTemplate jdbc3 = new JdbcTemplate() {
                @Override
                public int[] batchUpdate(String sql, BatchPreparedStatementSetter pss) {
                    return new int[pss.getBatchSize()];
                }
            };
            KafkaWriteService kafka3 = new KafkaWriteService(null, props) {
                @Override
                public void sendBatchAndAwait(List<KpiRecord> records) {
                    throw new RuntimeException("Simulated Kafka timeout");
                }
            };
            SftpMoveService move3 = new SftpMoveService(null, props) {
                @Override
                public void moveToDone(PmTask task) {
                    moveCalls3.incrementAndGet();
                }
            };
            BatchStatusUpdater updater3 = new BatchStatusUpdater(q3, null, null, null, props) {
                @Override
                public void enqueue(StatusUpdateEvent event) {
                    events3.add(event);
                    s3Done.countDown();
                }
            };
            TaskCompletionTracker tracker3 = new TaskCompletionTrackerImpl(q3, move3, updater3, props);
            PostgresWorker worker3 = new PostgresWorker(q3, jdbc3, counterGroupSqlRegistry, kafka3, tracker3, props);
            tracker3.startMoveWorkers();
            try {
                tracker3.registerTask(sampleTask(31L), 1);
                tracker3.registerTask(sampleTask(32L), 1);
                q3.dbQueue().put(new KpiRecord(31L, "ST1", 1, 1001, 1797667500L, 1, 2, 3, (short) 4, (short) 5));
                q3.dbQueue().put(new KpiRecord(32L, "ST2", 1, 1002, 1797667500L, 1, 2, 3, (short) 4, (short) 5));
                worker3.start();
                check(s3Done.await(5, TimeUnit.SECONDS), "Kafka failure flow timed out");
                check(moveCalls3.get() == 0, "SftpMove must NOT run when KafkaWrite fails");
                check(events3.size() == 2 && events3.stream().allMatch(e -> !e.success() && "KAFKA_WRITE".equals(e.stepName())),
                        "Expected 2 KAFKA_WRITE failure events, got " + events3);
                check(tracker3.getActiveTaskCount() == 0, "Active tasks not cleaned after KafkaWrite failure");
            } finally {
                worker3.drainAndAwait(Duration.ofSeconds(3));
                tracker3.drainMoveWorkersAndAwait(Duration.ofSeconds(3));
            }

            details.put("strictOrderVerified", timeline);
            details.put("postgresFailSkipsKafkaAndMove", true);
            details.put("kafkaFailMarksAllMixedBatchTasksFailed", true);
        });
    }

    @Override
    public VerificationSummaryResponse runAllVerifications() {
        long startNs = System.nanoTime();
        List<VerificationResult> results = List.of(
                verifyParser(),
                verifyTracker(),
                verifyPkSort(),
                verifySqlRegistry(),
                verifyPartitionJob(),
                verifyPostgresFlow()
        );
        int passed = (int) results.stream().filter(r -> "PASS".equals(r.status())).count();
        int failed = results.size() - passed;
        long totalMs = (System.nanoTime() - startNs) / 1_000_000L;
        return new VerificationSummaryResponse(
                failed == 0 ? "PASS" : "FAIL",
                results.size(),
                passed,
                failed,
                totalMs,
                results
        );
    }

    @FunctionalInterface
    private interface VerificationBody {
        void execute(Map<String, Object> details) throws Exception;
    }

    private VerificationResult runCase(String testName, VerificationBody body) {
        long startNs = System.nanoTime();
        Map<String, Object> details = new LinkedHashMap<>();
        try {
            body.execute(details);
            long durationMs = (System.nanoTime() - startNs) / 1_000_000L;
            return VerificationResult.pass(testName, durationMs, details);
        } catch (Throwable ex) {
            long durationMs = (System.nanoTime() - startNs) / 1_000_000L;
            String msg = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
            return VerificationResult.fail(testName, durationMs, details, msg);
        }
    }

    private static void check(boolean condition, String failureMessage) {
        if (!condition) {
            throw new IllegalStateException(failureMessage);
        }
    }

    private static void expectThrows(Class<? extends Throwable> expectedType, Runnable action, String failureMessage) {
        try {
            action.run();
        } catch (Throwable ex) {
            if (expectedType.isInstance(ex)) {
                return;
            }
            throw new IllegalStateException(failureMessage + " (got " + ex.getClass().getSimpleName() + ")", ex);
        }
        throw new IllegalStateException(failureMessage + " (no exception thrown)");
    }

    private static void verifyRoundTrip(List<KpiRecord> records, long expectedRopTime) {
        check(records.size() == 1000, "Round-trip expected 1000 records, got " + records.size());
        long g1 = records.stream().filter(r -> r.counterGroupId() == 1).count();
        long g2 = records.stream().filter(r -> r.counterGroupId() == 2).count();
        long missingC5 = records.stream().filter(r -> r.c5() == -1).count();
        check(g1 == 500 && g2 == 500, "Round-trip expected 500 group1 + 500 group2");
        check(missingC5 == 50, "Round-trip expected 50 missing c5 (-1), got " + missingC5);
        for (KpiRecord r : records) {
            check(r.ropTime() == expectedRopTime && r.c1() > 0 && r.c2() > 0 && r.c3() > 0 && r.c4() > 0,
                    "Round-trip record field validation failed: " + r);
        }
    }

    private static PmTask sampleTask(long id) {
        return new PmTask(
                id,
                "msg-verify-" + id,
                "STATION_001",
                "localhost",
                2222,
                "/upload/pm_verify_" + id + ".xml.gz",
                1797667500L,
                TaskStatus.PROCESSING,
                1,
                null,
                Instant.now(),
                Instant.now()
        );
    }

    private static PmEngineProperties isolatedProperties() {
        return isolatedProperties(5);
    }

    private static PmEngineProperties isolatedProperties(int postgresThreads) {
        return new PmEngineProperties(
                new PmEngineProperties.KafkaProperties("pm.notify.ready", "pm.kpi.ai", 30000, 2, 500, 2000),
                new PmEngineProperties.SftpProperties(
                        "localhost", 2222, "pmuser", "pmpass", "/upload", "/upload/done",
                        10000, 15000, 15000,
                        new PmEngineProperties.SftpPoolProperties(12, 8, 0, 200, 10000, 30000, 60000)
                ),
                new PmEngineProperties.EngineProperties(
                        1000, 1000, 5, 30, 300, 270000,
                        2000, 100000, 5000, 10000,
                        8, 25, 8, postgresThreads, 1000, 2000, 4, 500, 200,
                        new PmEngineProperties.BackpressureProperties(1000, 40000, 1000, 2000)
                ),
                new PmEngineProperties.PartitionProperties(3, 7, "0 5 0 * * *")
        );
    }

    private static <T> ObjectProvider<T> simpleProvider(Supplier<T> supplier) {
        return new ObjectProvider<>() {
            @Override
            public T getObject() throws BeansException {
                return supplier.get();
            }

            @Override
            public T getObject(Object... args) throws BeansException {
                return supplier.get();
            }

            @Override
            public T getIfAvailable() throws BeansException {
                return supplier.get();
            }

            @Override
            public T getIfUnique() throws BeansException {
                return supplier.get();
            }
        };
    }

    private static String buildSample3gppXml(int totalRecords, boolean omitCountersOnEven) {
        int group1Count = totalRecords / 2;
        StringBuilder sb = new StringBuilder(totalRecords * 160);
        sb.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
        sb.append("<measCollecFile xmlns=\"http://www.3gpp.org/ftp/specs/archive/32_series/32.435#measCollec\">\n");
        sb.append("  <fileHeader fileFormatVersion=\"32.435 V15.0\"><fileSender elementType=\"gNodeB\"/>");
        sb.append("<measCollec beginTime=\"2026-12-19T08:00:00Z\"/></fileHeader>\n");
        sb.append("  <measData>\n");
        sb.append("    <managedElement localDn=\"Station=STATION_001\"/>\n");
        appendMeasInfo(sb, 1, 0, group1Count, 1001, omitCountersOnEven);
        appendMeasInfo(sb, 2, group1Count, totalRecords - group1Count, 2001, omitCountersOnEven);
        sb.append("  </measData>\n</measCollecFile>\n");
        return sb.toString();
    }

    private static void appendMeasInfo(
            StringBuilder sb,
            int measInfoId,
            int startIndex,
            int count,
            int baseCellId,
            boolean omitCountersOnEven
    ) {
        sb.append("    <measInfo measInfoId=\"").append(measInfoId).append("\">\n");
        sb.append("      <granPeriod duration=\"PT300S\" endTime=\"2026-12-19T08:05:00Z\"/>\n");
        sb.append("      <measType p=\"1\">c1</measType>\n");
        sb.append("      <measType p=\"2\">c2</measType>\n");
        sb.append("      <measType p=\"3\">c3</measType>\n");
        sb.append("      <measType p=\"4\">c4</measType>\n");
        sb.append("      <measType p=\"5\">c5</measType>\n");
        for (int i = 0; i < count; i++) {
            int globalIdx = startIndex + i;
            int cellId = baseCellId + i;
            sb.append("      <measValue measObjLdn=\"Cell=").append(cellId).append("\">\n");
            sb.append("        <r p=\"1\">").append(100 + globalIdx).append("</r>\n");
            sb.append("        <r p=\"2\">").append(200 + globalIdx).append("</r>\n");
            if (omitCountersOnEven && globalIdx % 2 == 0) {
                sb.append("        <r p=\"4\">NIL</r>\n");
            } else {
                sb.append("        <r p=\"3\">").append(300 + globalIdx).append("</r>\n");
                sb.append("        <r p=\"4\">").append(40 + (globalIdx % 100)).append("</r>\n");
                sb.append("        <r p=\"5\">").append(50 + (globalIdx % 100)).append("</r>\n");
            }
            sb.append("      </measValue>\n");
        }
        sb.append("    </measInfo>\n");
    }

    private static byte[] gzip(byte[] raw) throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gzos = new GZIPOutputStream(baos)) {
            gzos.write(raw);
        }
        return baos.toByteArray();
    }
}
