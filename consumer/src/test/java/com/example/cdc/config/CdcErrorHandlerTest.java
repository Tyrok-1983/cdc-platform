package com.example.cdc.config;

import com.example.cdc.service.DlqPublisher;
import com.example.cdc.service.PayloadParseException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class CdcErrorHandlerTest {

    @Mock
    private Consumer<?, ?> consumer;
    @Mock
    private MessageListenerContainer container;
    @Mock
    private DlqPublisher dlqPublisher;

    private final ConsumerRecord<String, String> record =
            new ConsumerRecord<>("dbserver1.shop.orders", 0, 42, "3", "value");

    private CdcErrorHandler newHandler() {
        return new CdcErrorHandler(dlqPublisher, Duration.ofSeconds(10));
    }

    @Test
    void poisonMessageHandledPerRecordViaHandleOne() {
        boolean handled = newHandler().handleOne(new PayloadParseException("bad"), record, consumer, container);

        // запись считается обработанной: offset подтвердится, контейнер перейдёт к следующей
        assertThat(handled).isTrue();
        verify(dlqPublisher).publish(eq(record), any(PayloadParseException.class));
        verify(consumer, never()).seek(any(), anyLong());
        verify(container, never()).pausePartition(any());
    }

    @Test
    void nonPoisonDelegatedToHandleRemaining() {
        // вернём false — контейнер должен вызвать handleRemaining (здесь проверяем сам факт делегирования)
        assertThat(newHandler().handleOne(
                new DataAccessResourceFailureException("Connection refused"),
                record, consumer, container)).isFalse();
        verifyNoInteractions(dlqPublisher);
        verify(consumer, never()).seek(any(), anyLong());
    }

    @Test
    void transientFailureSeeksBackAndPausesPartition() {
        newHandler().handleRemaining(
                new DataAccessResourceFailureException("Connection refused"),
                List.of(record), consumer, container);

        verify(consumer).seek(new TopicPartition("dbserver1.shop.orders", 0), 42L);
        verify(container).pausePartition(new TopicPartition("dbserver1.shop.orders", 0));
        verifyNoInteractions(dlqPublisher);
    }

    @Test
    void repeatedTransientFailureDoesNotScheduleSecondPause() {
        CdcErrorHandler handler = newHandler();
        handler.handleRemaining(new DataAccessResourceFailureException("Connection refused"),
                List.of(record), consumer, container);
        handler.handleRemaining(new DataAccessResourceFailureException("Connection refused"),
                List.of(record), consumer, container);

        verify(container, times(1)).pausePartition(any());
        verify(consumer, times(2)).seek(any(), anyLong());
    }

    @Test
    void unknownFailureGoesToDlqNotInfiniteLoop() {
        newHandler().handleRemaining(new IllegalStateException("???"), List.of(record), consumer, container);

        verify(dlqPublisher).publish(eq(record), any(IllegalStateException.class));
        verify(consumer, never()).seek(any(), anyLong());
    }

    @Test
    void circuitBreakerOpenPausesInsteadOfDlq() {
        CircuitBreaker cb = CircuitBreaker.of("test", CircuitBreakerConfig.ofDefaults());
        CallNotPermittedException open = CallNotPermittedException.createCallNotPermittedException(cb);

        newHandler().handleRemaining(open, List.of(record), consumer, container);

        verify(consumer).seek(new TopicPartition("dbserver1.shop.orders", 0), 42L);
        verify(container).pausePartition(new TopicPartition("dbserver1.shop.orders", 0));
        verifyNoInteractions(dlqPublisher);
    }
}
