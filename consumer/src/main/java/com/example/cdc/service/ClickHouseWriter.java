package com.example.cdc.service;

import com.example.cdc.model.CdcEvent;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.core.IntervalFunction;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.function.Supplier;

/**
 * Идемпотентная запись в ClickHouse.
 *
 * Идемпотентность: ver = source.ts_ms события. Повторная обработка того же события
 * пишет строку с тем же (id, ver) — ReplacingMergeTree(ver) ORDER BY id схлопывает дубль
 * при слиянии; чтение через SELECT ... FINAL. Дубль не появляется в результатах запросов.
 *
 * Отказоустойчивость: retry с экспоненциальным backoff + circuit breaker.
 * Если БД недоступна, исключение уходит наружу — консюмер не подтверждает offset
 * и потребление ставится на паузу (см. CdcErrorHandler), данные не теряются.
 */
@Service
public class ClickHouseWriter {

    public static final String INSERT_SQL = """
            INSERT INTO shop_orders (id, customer, amount, status, op, ver, processed_at)
            VALUES (?, ?, ?, ?, ?, ?, now())
            """;

    private final JdbcTemplate jdbc;
    private final Retry retry;
    private final CircuitBreaker circuitBreaker;
    private final MeterRegistry metrics;

    public ClickHouseWriter(JdbcTemplate jdbc, MeterRegistry metrics) {
        this.jdbc = jdbc;
        this.metrics = metrics;

        RetryConfig retryConfig = RetryConfig.custom()
                .maxAttempts(3)
                .intervalFunction(IntervalFunction.ofExponentialBackoff(Duration.ofMillis(50), 2.0))
                .retryOnException(TransientErrors::isTransient)
                .build();
        this.retry = Retry.of("clickhouse", retryConfig);

        CircuitBreakerConfig cbConfig = CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(10)
                .minimumNumberOfCalls(10)
                .failureRateThreshold(50)
                .waitDurationInOpenState(Duration.ofSeconds(10))
                .permittedNumberOfCallsInHalfOpenState(3)
                .recordException(TransientErrors::isTransient)
                .build();
        this.circuitBreaker = CircuitBreaker.of("clickhouse", cbConfig);
    }

    public void write(CdcEvent event) {
        Supplier<Void> call = Retry.decorateSupplier(retry,
                CircuitBreaker.decorateSupplier(circuitBreaker, () -> doWrite(event)));
        try {
            call.get();
            metrics.counter("cdc.events.processed").increment();
        } catch (RuntimeException e) {
            metrics.counter("cdc.write.errors").increment();
            throw e;
        }
    }

    private Void doWrite(CdcEvent e) {
        jdbc.update(INSERT_SQL, ps -> {
            ps.setLong(1, e.id());
            ps.setString(2, e.customer());
            ps.setBigDecimal(3, e.amount());
            ps.setString(4, e.status());
            ps.setString(5, e.op());
            ps.setLong(6, e.sourceTsMs());
        });
        return null;
    }
}
