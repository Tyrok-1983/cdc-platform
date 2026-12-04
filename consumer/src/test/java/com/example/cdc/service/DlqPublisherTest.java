package com.example.cdc.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class DlqPublisherTest {

    @Mock
    private KafkaTemplate<String, String> kafka;

    /** Явно типизированный фьючерс: completedFuture(null) без цели выводится как Future<Object>. */
    private CompletableFuture<SendResult<String, String>> ok() {
        return CompletableFuture.completedFuture(null);
    }

    @Test
    void publishesOriginalRecordWithContext() throws Exception {
        doReturn(ok()).when(kafka).send(anyString(), anyString(), anyString());
        DlqPublisher publisher = new DlqPublisher(kafka, new ObjectMapper(), "cdc-dlq", new SimpleMeterRegistry());
        ConsumerRecord<String, String> record = new ConsumerRecord<>("dbserver1.shop.orders", 0, 42, "3", "broken");

        publisher.publish(record, new PayloadParseException("bad payload"));

        verify(kafka).send(eq("cdc-dlq"), eq("3"), anyString());
    }

    @Test
    void nullKeyIsHandled() throws Exception {
        doReturn(ok()).when(kafka).send(anyString(), isNull(), anyString());
        DlqPublisher publisher = new DlqPublisher(kafka, new ObjectMapper(), "cdc-dlq", new SimpleMeterRegistry());
        ConsumerRecord<String, String> record = new ConsumerRecord<>("t", 0, 1, null, "broken");

        publisher.publish(record, new IllegalArgumentException("oops"));

        verify(kafka).send(eq("cdc-dlq"), isNull(), anyString());
    }

    @Test
    void payloadContainsOffsetAndError() throws Exception {
        doReturn(ok()).when(kafka).send(anyString(), anyString(), anyString());
        DlqPublisher publisher = new DlqPublisher(kafka, new ObjectMapper(), "cdc-dlq", new SimpleMeterRegistry());
        ConsumerRecord<String, String> record = new ConsumerRecord<>("t", 2, 7, "k", "v");

        publisher.publish(record, new PayloadParseException("parse failed"));

        ArgumentCaptor<String> valueCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafka).send(eq("cdc-dlq"), eq("k"), valueCaptor.capture());
        assertThat(valueCaptor.getValue())
                .contains("\"originalOffset\":7")
                .contains("PayloadParseException")
                .contains("parse failed");
    }

    @Test
    void failedSendIsPropagatedSoOffsetIsNotAcked() {
        CompletableFuture<SendResult<String, String>> failed =
                CompletableFuture.failedFuture(new IllegalStateException("broker down"));
        doReturn(failed).when(kafka).send(anyString(), anyString(), anyString());
        DlqPublisher publisher = new DlqPublisher(kafka, new ObjectMapper(), "cdc-dlq", new SimpleMeterRegistry());
        ConsumerRecord<String, String> record = new ConsumerRecord<>("t", 0, 5, "k", "v");

        assertThatThrownBy(() -> publisher.publish(record, new PayloadParseException("boom")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("broker down");
    }
}
