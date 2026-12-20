package com.pm.core.ingestion;

import com.pm.core.model.message.NotifyReadyMessage;
import com.pm.core.repository.PmTaskRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class NotifyReadyConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotifyReadyConsumer.class);

    private final PmTaskRepository taskRepository;

    public NotifyReadyConsumer(PmTaskRepository taskRepository) {
        this.taskRepository = taskRepository;
    }

    @KafkaListener(
            topics = "#{@pmNotifyReadyTopic}",
            containerFactory = "notifyReadyBatchListenerFactory"
    )
    public void onBatch(List<NotifyReadyMessage> messages) {
        if (messages == null || messages.isEmpty()) {
            return;
        }
        List<NotifyReadyMessage> validMessages = messages.stream()
                .filter(m -> m != null
                        && m.messageId() != null && !m.messageId().isBlank()
                        && m.stationId() != null && !m.stationId().isBlank()
                        && m.sftpHost() != null && !m.sftpHost().isBlank()
                        && m.remoteFilePath() != null && !m.remoteFilePath().isBlank())
                .toList();
        if (validMessages.size() < messages.size()) {
            log.warn("Dropped {} invalid/poison-pill NotifyReadyMessage records out of {}",
                    messages.size() - validMessages.size(), messages.size());
        }
        if (validMessages.isEmpty()) {
            return;
        }
        long startNs = System.nanoTime();
        taskRepository.batchInsertReadyTasks(validMessages);
        long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
        log.info("Ingested batch of {} notifyReady messages into tbl_pm_task in {} ms", validMessages.size(), elapsedMs);
    }
}
