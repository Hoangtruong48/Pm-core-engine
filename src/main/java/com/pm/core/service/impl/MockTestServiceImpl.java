package com.pm.core.service.impl;

import com.jcraft.jsch.ChannelSftp;
import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.dto.request.NotifyBatchRequest;
import com.pm.core.dto.response.MockUploadResponse;
import com.pm.core.dto.response.NotifyBatchResponse;
import com.pm.core.engine.sftp.PooledSftpClient;
import com.pm.core.engine.sftp.SftpClientPool;
import com.pm.core.model.message.NotifyReadyMessage;
import com.pm.core.model.payload.SftpServerKey;
import com.pm.core.service.MockTestService;
import com.pm.core.service.MockXml3gppGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.io.ByteArrayInputStream;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.Vector;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

@Service
public class MockTestServiceImpl implements MockTestService {

    private static final Logger log = LoggerFactory.getLogger(MockTestServiceImpl.class);
    private static final DateTimeFormatter TS_FMT = DateTimeFormatter.ofPattern("yyyyMMddHHmmss").withZone(ZoneOffset.UTC);

    private final MockXml3gppGenerator xmlGenerator;
    private final SftpClientPool sftpClientPool;
    private final KafkaTemplate<String, NotifyReadyMessage> notifyReadyKafkaTemplate;
    private final PmEngineProperties properties;

    public MockTestServiceImpl(
            MockXml3gppGenerator xmlGenerator,
            SftpClientPool sftpClientPool,
            KafkaTemplate<String, NotifyReadyMessage> notifyReadyKafkaTemplate,
            PmEngineProperties properties
    ) {
        this.xmlGenerator = xmlGenerator;
        this.sftpClientPool = sftpClientPool;
        this.notifyReadyKafkaTemplate = notifyReadyKafkaTemplate;
        this.properties = properties;
    }

    @Override
    public MockUploadResponse mockUploadToSftp(int fileCount, int recordsPerFile, boolean gzip) throws Exception {
        long startNs = System.nanoTime();
        int safeCount = Math.max(1, fileCount);
        String uploadDir = normalizeDir(properties.sftp().uploadDir());
        SftpServerKey serverKey = new SftpServerKey(properties.sftp().defaultHost(), properties.sftp().defaultPort());
        Instant nowUtc = Instant.now();
        String batchTag = TS_FMT.format(nowUtc);
        String ext = gzip ? ".xml.gz" : ".xml";

        List<String> uploadedPaths = Collections.synchronizedList(new ArrayList<>(safeCount));
        int uploadThreads = Math.min(safeCount, Math.max(1, Math.min(8, properties.sftp().pool().maxTotalPerKey())));
        int chunkSize = (safeCount + uploadThreads - 1) / uploadThreads;

        ExecutorService uploadPool = Executors.newFixedThreadPool(uploadThreads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int start = 0; start < safeCount; start += chunkSize) {
                int chunkStart = start;
                int chunkEnd = Math.min(start + chunkSize, safeCount);
                futures.add(uploadPool.submit(() -> {
                    uploadChunk(serverKey, uploadDir, batchTag, ext, chunkStart, chunkEnd, recordsPerFile, gzip, nowUtc, uploadedPaths);
                    return null;
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
        } catch (Exception ex) {
            uploadPool.shutdownNow();
            throw ex;
        } finally {
            uploadPool.shutdown();
            if (!uploadPool.awaitTermination(15, TimeUnit.SECONDS)) {
                uploadPool.shutdownNow();
            }
        }

        Collections.sort(uploadedPaths);
        long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
        log.info("Mock uploaded {} files ({} records/file, gzip={}) to SFTP in {} ms",
                uploadedPaths.size(), recordsPerFile, gzip, elapsedMs);
        return new MockUploadResponse(uploadedPaths.size(), recordsPerFile, gzip, elapsedMs, uploadedPaths);
    }

    @Override
    public NotifyBatchResponse publishNotifyReadyBatch(int count, boolean padMissing, NotifyBatchRequest request) throws Exception {
        long startNs = System.nanoTime();
        String topic = properties.kafka().notifyReadyTopic();
        String defaultHost = properties.sftp().defaultHost();
        int defaultPort = properties.sftp().defaultPort();
        String uploadDir = normalizeDir(properties.sftp().uploadDir());
        long ropEpoch = Instant.now().getEpochSecond();

        List<String> targetPaths = resolveTargetPaths(request, count, padMissing, defaultHost, defaultPort, uploadDir);
        String runTag = TS_FMT.format(Instant.now()) + "-" + UUID.randomUUID().toString().substring(0, 6);

        CompletableFuture<?>[] futures = new CompletableFuture<?>[targetPaths.size()];
        List<String> sampleIds = new ArrayList<>(Math.min(10, targetPaths.size()));

        for (int i = 0; i < targetPaths.size(); i++) {
            int seq = i + 1;
            String messageId = String.format("msg-%s-%04d", runTag, seq);
            String stationId = String.format("STATION_%03d", (i % 2000) + 1);
            String remotePath = targetPaths.get(i);

            NotifyReadyMessage msg = new NotifyReadyMessage(
                    messageId, stationId, defaultHost, defaultPort, remotePath, ropEpoch
            );
            futures[i] = notifyReadyKafkaTemplate.send(topic, stationId, msg);
            if (sampleIds.size() < 10) {
                sampleIds.add(messageId);
            }
        }

        CompletableFuture.allOf(futures).get(properties.kafka().sendTimeoutMs(), TimeUnit.MILLISECONDS);
        long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
        log.info("Published {} NotifyReadyMessage records to topic {} in {} ms", targetPaths.size(), topic, elapsedMs);
        return new NotifyBatchResponse(targetPaths.size(), topic, elapsedMs, sampleIds);
    }

    private void uploadChunk(
            SftpServerKey serverKey,
            String uploadDir,
            String batchTag,
            String ext,
            int startIdx,
            int endIdx,
            int recordsPerFile,
            boolean gzip,
            Instant ropTimeUtc,
            List<String> uploadedPaths
    ) throws Exception {
        PooledSftpClient client = sftpClientPool.borrowClient(serverKey);
        boolean broken = false;
        try {
            ChannelSftp channel = client.channel();
            for (int i = startIdx; i < endIdx; i++) {
                int seq = i + 1;
                String stationId = String.format("STATION_%03d", (i % 2000) + 1);
                String fileName = String.format("pm_%s_%s_%04d%s", stationId.toLowerCase(), batchTag, seq, ext);
                String remotePath = uploadDir + "/" + fileName;

                byte[] payload = xmlGenerator.generate(stationId, seq, recordsPerFile, gzip, ropTimeUtc);
                try (ByteArrayInputStream bais = new ByteArrayInputStream(payload)) {
                    channel.put(bais, remotePath, ChannelSftp.OVERWRITE);
                }
                uploadedPaths.add(remotePath);
            }
        } catch (Exception ex) {
            broken = true;
            throw ex;
        } finally {
            if (broken || !client.isConnected()) {
                sftpClientPool.invalidateQuietly(serverKey, client);
            } else {
                sftpClientPool.returnClient(serverKey, client);
            }
        }
    }

    private List<String> resolveTargetPaths(
            NotifyBatchRequest request,
            int requestedCount,
            boolean padMissing,
            String host,
            int port,
            String uploadDir
    ) throws Exception {
        if (request != null && request.remoteFilePaths() != null && !request.remoteFilePaths().isEmpty()) {
            return request.remoteFilePaths();
        }
        int safeCount = Math.max(1, requestedCount);
        List<String> existingFiles = listUploadFiles(new SftpServerKey(host, port), uploadDir);

        if (existingFiles.size() >= safeCount) {
            return existingFiles.subList(0, safeCount);
        }
        if (!existingFiles.isEmpty() && !padMissing) {
            return existingFiles;
        }

        List<String> paths = new ArrayList<>(safeCount);
        paths.addAll(existingFiles);
        String batchTag = TS_FMT.format(Instant.now());
        for (int i = paths.size(); i < safeCount; i++) {
            int seq = i + 1;
            String stationId = String.format("station_%03d", (i % 2000) + 1);
            paths.add(String.format("%s/pm_%s_%s_%04d.xml.gz", uploadDir, stationId, batchTag, seq));
        }
        return paths;
    }

    @SuppressWarnings("unchecked")
    private List<String> listUploadFiles(SftpServerKey serverKey, String uploadDir) throws Exception {
        try {
            return sftpClientPool.execute(serverKey, channel -> {
                Vector<ChannelSftp.LsEntry> entries = channel.ls(uploadDir);
                List<String> files = new ArrayList<>();
                for (ChannelSftp.LsEntry entry : entries) {
                    String name = entry.getFilename();
                    if (".".equals(name) || "..".equals(name) || entry.getAttrs().isDir()) {
                        continue;
                    }
                    if (name.endsWith(".xml") || name.endsWith(".xml.gz")) {
                        files.add(uploadDir + "/" + name);
                    }
                }
                Collections.sort(files);
                return files;
            });
        } catch (Exception ex) {
            log.warn("Unable to scan SFTP directory {} ({}), falling back to synthetic paths", uploadDir, ex.getMessage());
            return List.of();
        }
    }

    private static String normalizeDir(String dir) {
        if (dir == null || dir.isBlank()) {
            return "/upload";
        }
        String trimmed = dir.trim();
        while (trimmed.length() > 1 && trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }
}
