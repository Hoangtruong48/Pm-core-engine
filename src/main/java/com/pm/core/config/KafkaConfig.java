package com.pm.core.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pm.core.config.properties.PmEngineProperties;
import com.pm.core.model.message.KpiAiMessage;
import com.pm.core.model.message.NotifyReadyMessage;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    @Bean("pmNotifyReadyTopic")
    public String pmNotifyReadyTopic(PmEngineProperties properties) {
        return properties.kafka().notifyReadyTopic();
    }

    @Bean
    public ConsumerFactory<String, NotifyReadyMessage> notifyReadyConsumerFactory(
            KafkaProperties springKafkaProperties,
            PmEngineProperties pmProperties,
            ObjectMapper objectMapper
    ) {
        Map<String, Object> props = new HashMap<>(springKafkaProperties.buildConsumerProperties(null));
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, pmProperties.kafka().consumerMaxPollRecords());
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, pmProperties.kafka().consumerFetchMaxWaitMs());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        JsonDeserializer<NotifyReadyMessage> delegate = new JsonDeserializer<>(NotifyReadyMessage.class, objectMapper, false);
        delegate.addTrustedPackages("com.pm.core.model.message", "com.pm.core.model");

        ErrorHandlingDeserializer<NotifyReadyMessage> safeValueDeserializer = new ErrorHandlingDeserializer<>(delegate);
        safeValueDeserializer.setFailedDeserializationFunction(failedInfo -> {
            String raw = failedInfo.getData() != null
                    ? new String(failedInfo.getData(), StandardCharsets.UTF_8)
                    : "<null>";
            log.error("Skipping poison-pill NotifyReadyMessage on topic {}: raw={}",
                    failedInfo.getTopic(), raw, failedInfo.getException());
            return null;
        });

        return new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), safeValueDeserializer);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, NotifyReadyMessage> notifyReadyBatchListenerFactory(
            ConsumerFactory<String, NotifyReadyMessage> notifyReadyConsumerFactory,
            PmEngineProperties pmProperties
    ) {
        ConcurrentKafkaListenerContainerFactory<String, NotifyReadyMessage> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(notifyReadyConsumerFactory);
        factory.setBatchListener(true);
        factory.setConcurrency(pmProperties.kafka().consumerConcurrency());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        return factory;
    }

    @Bean
    public ProducerFactory<String, KpiAiMessage> kpiAiProducerFactory(
            KafkaProperties springKafkaProperties,
            ObjectMapper objectMapper
    ) {
        Map<String, Object> props = new HashMap<>(springKafkaProperties.buildProducerProperties(null));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        JsonSerializer<KpiAiMessage> valueSerializer = new JsonSerializer<>(objectMapper);
        valueSerializer.setAddTypeInfo(false);
        return new DefaultKafkaProducerFactory<>(props, new StringSerializer(), valueSerializer);
    }

    @Bean
    public KafkaTemplate<String, KpiAiMessage> kpiAiKafkaTemplate(
            ProducerFactory<String, KpiAiMessage> kpiAiProducerFactory
    ) {
        return new KafkaTemplate<>(kpiAiProducerFactory);
    }

    @Bean
    public ProducerFactory<String, NotifyReadyMessage> notifyReadyProducerFactory(
            KafkaProperties springKafkaProperties,
            ObjectMapper objectMapper
    ) {
        Map<String, Object> props = new HashMap<>(springKafkaProperties.buildProducerProperties(null));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        JsonSerializer<NotifyReadyMessage> valueSerializer = new JsonSerializer<>(objectMapper);
        valueSerializer.setAddTypeInfo(false);
        return new DefaultKafkaProducerFactory<>(props, new StringSerializer(), valueSerializer);
    }

    @Bean
    public KafkaTemplate<String, NotifyReadyMessage> notifyReadyKafkaTemplate(
            ProducerFactory<String, NotifyReadyMessage> notifyReadyProducerFactory
    ) {
        return new KafkaTemplate<>(notifyReadyProducerFactory);
    }
}
