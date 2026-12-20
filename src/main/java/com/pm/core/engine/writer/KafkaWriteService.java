package com.pm.core.engine.writer;

import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.model.entity.KpiRecord;
import com.pm.core.model.message.KpiAiMessage;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

@Service
public class KafkaWriteService {

    private final KafkaTemplate<String, KpiAiMessage> kpiAiKafkaTemplate;
    private final String kpiAiTopic;
    private final long sendTimeoutMs;

    public KafkaWriteService(
            KafkaTemplate<String, KpiAiMessage> kpiAiKafkaTemplate,
            PmEngineProperties properties
    ) {
        this.kpiAiKafkaTemplate = kpiAiKafkaTemplate;
        this.kpiAiTopic = properties.kafka().kpiAiTopic();
        this.sendTimeoutMs = properties.kafka().sendTimeoutMs();
    }

    public void sendBatchAndAwait(List<KpiRecord> records) throws Exception {
        if (records == null || records.isEmpty()) {
            return;
        }
        CompletableFuture<?>[] futures = new CompletableFuture<?>[records.size()];
        for (int i = 0; i < records.size(); i++) {
            KpiRecord record = records.get(i);
            String key = record.stationId() + ":" + record.cellId();
            KpiAiMessage payload = record.toKpiAiMessage();
            CompletableFuture<SendResult<String, KpiAiMessage>> future =
                    kpiAiKafkaTemplate.send(kpiAiTopic, key, payload);
            futures[i] = future;
        }
        CompletableFuture.allOf(futures).get(sendTimeoutMs, TimeUnit.MILLISECONDS);
    }
}
