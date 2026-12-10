package com.example.cdc.service;

import com.example.cdc.model.CdcEvent;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.retry.RetryRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.PreparedStatementSetter;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ClickHouseWriterTest {

    @Mock
    private JdbcTemplate jdbc;
    @Mock
    private PreparedStatement statement;

    private ClickHouseWriter writer;

    private static final CdcEvent EVENT =
            new CdcEvent("c", 3L, "Ivan", new BigDecimal("150.50"), "PAID", 4242L, false);

    @BeforeEach
    void setUp() {
        // конфигурация повторяет прод: параметры — как в application.yml (resilience4j.*),
        // предикат классификации — как в Resilience4jConfig (RetryConfigCustomizer).
        // Без retryOnException ретрай resilience4j по умолчанию повторял бы ВСЕ исключения —
        // включая не-временные, что не соответствует прод-поведению.
        RetryRegistry retryRegistry = RetryRegistry.of(
                RetryConfig.custom()
                        .maxAttempts(3)
                        .retryOnException(TransientErrors::isTransient)
                        .build());
        CircuitBreakerRegistry cbRegistry = CircuitBreakerRegistry.of(
                CircuitBreakerConfig.custom()
                        .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                        .slidingWindowSize(10)
                        .minimumNumberOfCalls(10)
                        .failureRateThreshold(50)
                        .recordException(TransientErrors::isTransient)
                        .build());
        writer = new ClickHouseWriter(jdbc, new SimpleMeterRegistry(), retryRegistry, cbRegistry);
    }

    @Test
    void writesAllMappedFields() throws SQLException {
        writer.write(EVENT);

        ArgumentCaptor<PreparedStatementSetter> captor = ArgumentCaptor.forClass(PreparedStatementSetter.class);
        verify(jdbc, times(1)).update(eq(ClickHouseWriter.INSERT_SQL), captor.capture());
        captor.getValue().setValues(statement);

        verify(statement).setLong(1, 3L);
        verify(statement).setString(2, "Ivan");
        verify(statement).setBigDecimal(3, new BigDecimal("150.50"));
        verify(statement).setString(4, "PAID");
        verify(statement).setString(5, "c");
        verify(statement).setInt(6, 0);
        verify(statement).setLong(7, 4242L);
    }

    @Test
    void transientFailureIsRetriedThreeTimesThenPropagates() {
        when(jdbc.update(anyString(), any(PreparedStatementSetter.class)))
                .thenThrow(new DataAccessResourceFailureException("Connection refused"));

        assertThatThrownBy(() -> writer.write(EVENT))
                .isInstanceOf(DataAccessResourceFailureException.class);

        // maxAttempts = 3
        verify(jdbc, times(3)).update(anyString(), any(PreparedStatementSetter.class));
    }

    @Test
    void circuitBreakerOpensAndRejectsCallsWithoutTouchingJdbc() {
        when(jdbc.update(anyString(), any(PreparedStatementSetter.class)))
                .thenThrow(new DataAccessResourceFailureException("Connection refused"));

        // 3 события x 3 попытки = 9 вызовов; CB ещё закрыт (минимум 10 вызовов)
        for (int i = 0; i < 3; i++) {
            assertThatThrownBy(() -> writer.write(EVENT))
                    .isInstanceOf(DataAccessResourceFailureException.class);
        }

        // 4-е событие: 10-й вызов открывает CB, дальнейшие попытки получают CallNotPermittedException
        assertThatThrownBy(() -> writer.write(EVENT))
                .isInstanceOf(CallNotPermittedException.class);

        // jdbc дёрнули ровно 10 раз — открытый CB больше не пропускает вызовы
        verify(jdbc, times(10)).update(anyString(), any(PreparedStatementSetter.class));
    }

    @Test
    void circuitBreakerOpenIsTreatedAsTransient() {
        CircuitBreaker cb = CircuitBreaker.of("test", CircuitBreakerConfig.ofDefaults());
        CallNotPermittedException open = CallNotPermittedException.createCallNotPermittedException(cb);

        // открытый CB не должен уводить события в DLQ — это временный сбой
        assertThat(TransientErrors.isTransient(open)).isTrue();
    }

    @Test
    void nonTransientErrorIsNotRetried() {
        when(jdbc.update(anyString(), any(PreparedStatementSetter.class)))
                .thenThrow(new org.springframework.dao.DataIntegrityViolationException("bad data"));

        assertThatThrownBy(() -> writer.write(EVENT))
                .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);

        verify(jdbc, times(1)).update(anyString(), any(PreparedStatementSetter.class));
    }
}
