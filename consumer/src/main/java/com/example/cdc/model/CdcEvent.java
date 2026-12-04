package com.example.cdc.model;

import java.math.BigDecimal;

/**
 * Нормализованное событие Debezium.
 * ver = source.ts_ms — одинаковый для одного и того же события,
 * что делает запись в ClickHouse идемпотентной (ReplacingMergeTree(ver)).
 */
public record CdcEvent(String op, long id, String customer, BigDecimal amount, String status, long sourceTsMs) {
}
