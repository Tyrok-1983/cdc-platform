package com.example.cdc.config;

import com.example.cdc.service.TransientErrors;
import io.github.resilience4j.common.circuitbreaker.configuration.CircuitBreakerConfigCustomizer;
import io.github.resilience4j.common.retry.configuration.RetryConfigCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.function.Predicate;

/**
 * Связка Resilience4j-конфига из application.yml с классификацией ошибок.
 *
 * Все ПАРАМЕТРЫ (попытки, backoff, окно CB, пороги) заданы в application.yml
 * в разделе resilience4j.*. Здесь — только предикат «какие ошибки временные»:
 * это логика классификации (TransientErrors), а не параметр настройки,
 * и в yaml она выражается только списком классов (что теряет анализ причин и текстов).
 */
@Configuration
public class Resilience4jConfig {

    @Bean
    RetryConfigCustomizer clickhouseRetryCustomizer() {
        // явная типизация Predicate<Throwable>: без неё javac в перегруженном
        // вызове retryOnException/retryOnResult не может вывести тип method reference
        Predicate<Throwable> transientCheck = TransientErrors::isTransient;
        return RetryConfigCustomizer.of("clickhouse",
                builder -> builder.retryOnException(transientCheck));
    }

    @Bean
    CircuitBreakerConfigCustomizer clickhouseCircuitBreakerCustomizer() {
        Predicate<Throwable> transientCheck = TransientErrors::isTransient;
        return CircuitBreakerConfigCustomizer.of("clickhouse",
                builder -> builder.recordException(transientCheck));
    }
}
