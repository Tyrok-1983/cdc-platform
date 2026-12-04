package com.example.cdc.config;

import com.example.cdc.service.DlqPublisher;
import com.example.cdc.service.PayloadParseException;
import com.example.cdc.service.TransientErrors;
import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Маршрутизация ошибок обработки:
 * <ul>
 *   <li>«Ядовитое» сообщение (не парсится, не вылечится повтором) -> DLQ, offset подтверждается;</li>
 *   <li>Временный сбой инфраструктуры (ClickHouse/Kafka недоступны) -> seek назад + пауза
 *       партиции на N секунд. Offset не подтверждается, данные не теряются.</li>
 * </ul>
 */
public class CdcErrorHandler implements CommonErrorHandler {

    private static final Logger log = LoggerFactory.getLogger(CdcErrorHandler.class);

    private final DlqPublisher dlqPublisher;
    private final Duration resumeAfter;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final Map<TopicPartition, Boolean> paused = new HashMap<>();

    public CdcErrorHandler(DlqPublisher dlqPublisher, Duration resumeAfter) {
        this.dlqPublisher = dlqPublisher;
        this.resumeAfter = resumeAfter;
    }

    @Override
    public void handleRemaining(Exception thrownException,
                                List<ConsumerRecord<?, ?>> records,
                                Consumer<?, ?> consumer,
                                MessageListenerContainer container) {
        if (isPoison(thrownException)) {
            for (ConsumerRecord<?, ?> record : records) {
                dlqPublisher.publish(record, thrownException);
            }
            return; // offset подтверждается, потребление продолжается
        }
        if (TransientErrors.isTransient(thrownException)) {
            log.warn("transient failure ({}), pausing partitions for {}: {}",
                    thrownException.getClass().getSimpleName(), resumeAfter, thrownException.getMessage());
            for (ConsumerRecord<?, ?> record : records) {
                TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                consumer.seek(tp, record.offset());
                if (paused.putIfAbsent(tp, true) == null) {
                    container.pausePartition(tp);
                    scheduler.schedule(() -> resume(container, tp),
                            resumeAfter.toMillis(), TimeUnit.MILLISECONDS);
                }
            }
            return;
        }
        // неизвестная ошибка: безопаснее отправить в DLQ, чем крутить offset в вечном цикле
        log.error("unknown failure, routing to DLQ", thrownException);
        for (ConsumerRecord<?, ?> record : records) {
            dlqPublisher.publish(record, thrownException);
        }
    }

    private void resume(MessageListenerContainer container, TopicPartition tp) {
        container.resumePartition(tp);
        paused.remove(tp);
    }

    private boolean isPoison(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof PayloadParseException
                    || c instanceof JsonProcessingException
                    || c instanceof IllegalArgumentException) {
                return true;
            }
            if (c instanceof DataAccessException) {
                return !TransientErrors.isTransient(t);
            }
        }
        return false;
    }
}
