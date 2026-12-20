package com.pm.core.config.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "pm")
public record PmEngineProperties(
        KafkaProperties kafka,
        SftpProperties sftp,
        EngineProperties engine,
        PartitionProperties partition
) {

    public record KafkaProperties(
            String notifyReadyTopic,
            String kpiAiTopic,
            long sendTimeoutMs,
            int consumerConcurrency,
            int consumerMaxPollRecords,
            int consumerFetchMaxWaitMs
    ) {
    }

    public record SftpProperties(
            String defaultHost,
            int defaultPort,
            String username,
            String password,
            String uploadDir,
            String doneDir,
            int connectTimeoutMs,
            int readTimeoutMs,
            int serverAliveIntervalMs,
            SftpPoolProperties pool
    ) {
    }

    public record SftpPoolProperties(
            int maxTotalPerKey,
            int maxIdlePerKey,
            int minIdlePerKey,
            int maxTotal,
            long maxWaitMs,
            long evictionIntervalMs,
            long minEvictableIdleMs
    ) {
    }

    public record EngineProperties(
            long pollFixedDelayMs,
            int pollBatchSize,
            int maxRetryCount,
            int retryDelaySeconds,
            int staleProcessingTimeoutSeconds,
            long staleTrackerMaxAgeMs,
            int fileQueueCapacity,
            int dbQueueCapacity,
            int sftpMoveQueueCapacity,
            int statusUpdateQueueCapacity,
            int sftpDownloadThreads,
            int sftpChunkSize,
            int parseThreads,
            int postgresThreads,
            int postgresBatchSize,
            int postgresDrainSize,
            int sftpMoveThreads,
            int statusUpdaterBatchSize,
            long statusUpdaterFlushIntervalMs,
            BackpressureProperties backpressure
    ) {
    }

    public record BackpressureProperties(
            int minFileQueueFree,
            int minDbQueueFree,
            int minSftpMoveQueueFree,
            int maxInFlightTasks
    ) {
    }

    public record PartitionProperties(
            int preCreateDays,
            int retentionDays,
            String maintenanceCron
    ) {
    }
}
