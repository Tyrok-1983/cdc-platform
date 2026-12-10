package com.example.cdc.service;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.springframework.dao.TransientDataAccessException;

import java.io.IOException;
import java.util.Locale;

/**
 * Классификация ошибок: временные (инфраструктура) -> ретрай/пауза,
 * остальные -> «ядовитое» сообщение -> DLQ.
 */
public final class TransientErrors {

    private TransientErrors() {
    }

    public static boolean isTransient(Throwable t) {
        return ExceptionUtils.getThrowableList(t).stream()
                .anyMatch(TransientErrors::isTransientCause);
    }

    private static boolean isTransientCause(Throwable c) {
        if (c instanceof TransientDataAccessException
                // открытый circuit breaker — временная недоступность, а не «ядовитое» сообщение
                || c instanceof CallNotPermittedException
                || c instanceof IOException) {
            return true;
        }
        String message = c.getMessage();
        if (StringUtils.isBlank(message)) {
            return false;
        }
        String s = message.toLowerCase(Locale.ROOT);
        return StringUtils.containsAny(s,
                "connection refused",
                "connection reset",
                "timed out",
                "timeout",
                "unreachable",
                "failed to connect");
    }
}
