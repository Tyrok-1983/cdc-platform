package com.example.cdc.model;

import java.math.BigDecimal;

/**
 * Нормализованное событие Debezium.
 *
 * lsn = source.lsn — логическая позиция записи в WAL PostgreSQL, монотонно возрастает.
 * Повторная обработка того же события пишет строку с тем же (id, lsn) —
 * ReplacingMergeTree(ver) ORDER BY id схлопывает дубль при слиянии, чтение через SELECT ... FINAL.
 * В отличие от ts_ms, LSN гарантирует строгий порядок версий одной строки:
 * два UPDATE в одну миллисекунду не схлопнутся в произвольную.
 *
 * Снапшот-события (op='r') не имеют LSN — для них lsn=0: снапшот всегда «старше»
 * любого стримингового события (LSN > 0), порядок версий сохраняется.
 *
 * deleted=true для op='d' — строка-надгробие с before-образом;
 * чтение живых данных: SELECT ... FINAL WHERE deleted = 0.
 */
public record CdcEvent(String op, long id, String customer, BigDecimal amount,
                       String status, long lsn, boolean deleted) {
}
