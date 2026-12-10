package com.example.cdc.service;

import com.example.cdc.model.CdcEvent;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryRegistry;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.function.Supplier;

/**
 * Идемпотентная запись в ClickHouse.
 *
 * Идемпотентность: ver = source.lsn события (позиция WAL, монотонно возрастает).
 * Повторная обработка того же события пишет строку с тем же (id, ver) —
 * ReplacingMergeTree(ver) ORDER BY id схлопывает дубль при слиянии;
 * чтение живых данных — SELECT ... FINAL WHERE deleted = 0.
 *
 * Удаления: DELETE из Postgres приходит как op='d' — пишется строка-надгробие
 * с before-образом и deleted=1; FINAL выбирает строку с максимальным ver,
 * поэтому после DELETE живой версии у id не остаётся.
 *
 * Отказоустойчивость: retry с экспоненциальным backoff + circuit breaker.
 * Параметры обоих — в application.yml (resilience4j.*), бины реестров
 * создаёт resilience4j-spring-boot3. Если БД недоступна, исключение уходит наружу —
 * консюмер не подтверждает offset и потребление ставится на паузу
 * (см. CdcErrorHandler), данные не теряются.
 */
@Service
public class ClickHouseWriter {

    public static final String INSERT_SQL = """
            INSERT INTO shop_orders (id, customer, amount, status, op, deleted, ver, processed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, now())
            """;

    private final JdbcTemplate jdbc;
    private final MeterRegistry metrics;
    private final Retry retry;
    private final CircuitBreaker circuitBreaker;

    public ClickHouseWriter(JdbcTemplate jdbc,
                            MeterRegistry metrics,
                            RetryRegistry retryRegistry,
                            CircuitBreakerRegistry circuitBreakerRegistry) {
        this.jdbc = jdbc;
        this.metrics = metrics;
        this.retry = retryRegistry.retry("clickhouse");
        this.circuitBreaker = circuitBreakerRegistry.circuitBreaker("clickhouse");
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
            ps.setInt(6, e.deleted() ? 1 : 0);
            ps.setLong(7, e.lsn());
        });
        return null;
    }
}
