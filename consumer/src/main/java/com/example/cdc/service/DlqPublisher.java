package com.example.cdc.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Публикация «ядовитых» сообщений в DLQ.
 *
 * Контракт: отправка синхронная. Если отправить не удалось —
 * исключение пробрасывается наверх, offset не подтверждается,
 * событие вернётся на обработку. Потери данных нет.
 */
@Service
public class DlqPublisher {

    private static final Logger log = LoggerFactory.getLogger(DlqPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final String dlqTopic;
    private final MeterRegistry meterRegistry;

    public DlqPublisher(KafkaTemplate<String, String> kafka,
                        ObjectMapper objectMapper,
                        @Value("${cdc.dlq-topic:cdc-dlq}") String dlqTopic,
                        MeterRegistry meterRegistry) {
        this.kafka = kafka;
        this.objectMapper = objectMapper;
        this.dlqTopic = dlqTopic;
        this.meterRegistry = meterRegistry;
    }

    /**
     * Публикует необработанное сообщение в DLQ с контекстом ошибки.
     *
     * @throws IllegalStateException если сериализация или отправка в Kafka не удалась:
     *         событие не подтверждено и будет обработано повторно.
     */
    public void publish(ConsumerRecord<?, ?> record, Exception cause) {
        String payload;
        try {
            payload = objectMapper.writeValueAsString(new DlqEnvelope(record, cause));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(
                    "failed to serialize DLQ payload for topic " + dlqTopic, e);
        }
        // CommonErrorHandler отдаёт ConsumerRecord<?, ?>; типы в рантайме — String,
        // но компилятор этого не знает. null сохраняем как null, а не как строку "null".
        String key = record.key() == null ? null : String.valueOf(record.key());
        try {
            kafka.send(dlqTopic, key, payload)
                    .get(10, TimeUnit.SECONDS);
            meterRegistry.counter("cdc.dlq.published").increment();
            log.warn("routed record {}:{}:{} to DLQ topic {}: {}",
                    record.topic(), record.partition(), record.offset(), dlqTopic,
                    cause != null ? cause.getMessage() : "no cause");
        } catch (ExecutionException e) {
            // разворачиваем фьючерс до реальной причины: её тип и текст
            // сохраняются — это попадает в сообщение исключения и в логи
            Throwable real = e.getCause() == null ? e : e.getCause();
            if (real instanceof RuntimeException re) throw re;
            if (real instanceof Error err) throw err;
            throw new IllegalStateException(
                    "failed to publish record to DLQ topic " + dlqTopic + ": " + real, real);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while publishing to DLQ topic " + dlqTopic, e);
        } catch (TimeoutException e) {
            throw new IllegalStateException("timeout while publishing to DLQ topic " + dlqTopic, e);
        }
    }

    /** Запись в DLQ: оригинал + контекст ошибки. */
    static class DlqEnvelope {
        public final String originalTopic;
        public final int originalPartition;
        public final long originalOffset;
        public final String originalKey;
        public final String originalValue;
        public final String errorClass;
        public final String errorMessage;

        DlqEnvelope(ConsumerRecord<?, ?> record, Exception cause) {
            this.originalTopic = record.topic();
            this.originalPartition = record.partition();
            this.originalOffset = record.offset();
            this.originalKey = record.key() == null ? null : String.valueOf(record.key());
            this.originalValue = record.value() == null ? null : String.valueOf(record.value());
            this.errorClass = cause == null ? null : cause.getClass().getName();
            this.errorMessage = cause == null ? null : cause.getMessage();
        }
    }
}
