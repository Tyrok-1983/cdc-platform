package com.example.cdc.listener;

import com.example.cdc.service.ClickHouseWriter;
import com.example.cdc.service.DebeziumEventParser;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class OrderEventListener {

    private final DebeziumEventParser parser;
    private final ClickHouseWriter writer;
    private final MeterRegistry metrics;

    @KafkaListener(topics = "${cdc.source-topic:dbserver1.shop.orders}",
            containerFactory = "cdcContainerFactory")
    public void onMessage(ConsumerRecord<String, String> record) {
        metrics.counter("cdc.events.received").increment();
        parser.parse(record.key(), record.value()).ifPresent(writer::write);
    }
}
