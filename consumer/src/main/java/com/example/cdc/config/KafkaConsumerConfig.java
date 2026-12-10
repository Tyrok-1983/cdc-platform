package com.example.cdc.config;

import com.example.cdc.service.DlqPublisher;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;

import java.time.Duration;

@Configuration
@EnableKafka
public class KafkaConsumerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> cdcContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            DlqPublisher dlqPublisher,
            @Value("${cdc.resume-delay:10s}") Duration resumeDelay,
            @Value("${cdc.concurrency:1}") int concurrency) {

        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        // concurrency <= числа партиций топика; масштабирование — N партиций + N инстансов
        factory.setConcurrency(concurrency);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        factory.setCommonErrorHandler(new CdcErrorHandler(dlqPublisher, resumeDelay));
        return factory;
    }
}
