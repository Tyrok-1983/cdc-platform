package com.example.cdc.service;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.springframework.dao.TransientDataAccessException;

import java.io.IOException;

/**
 * Классификация ошибок: временные (инфраструктура) -> ретрай/пауза,
 * остальные -> «ядовитое» сообщение -> DLQ.
 */
public final class TransientErrors {

    private TransientErrors() {
    }

    public static boolean isTransient(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof TransientDataAccessException) {
                return true;
            }
            if (c instanceof CallNotPermittedException) {
                // открытый circuit breaker — временная недоступность, а не «ядовитое» сообщение
                return true;
            }
            if (c instanceof IOException) {
                return true;
            }
            String m = c.getMessage();
            if (m != null) {
                String s = m.toLowerCase();
                if (s.contains("connection refused")
                        || s.contains("connection reset")
                        || s.contains("timed out")
                        || s.contains("timeout")
                        || s.contains("unreachable")
                        || s.contains("failed to connect")) {
                    return true;
                }
            }
        }
        return false;
    }
}
