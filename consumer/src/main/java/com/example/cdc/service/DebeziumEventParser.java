package com.example.cdc.service;

import com.example.cdc.model.CdcEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.Set;

/**
 * Парсер Debezium-конверта (JsonConverter, schemas.enable=false):
 * value = { before, after, source, op, ts_ms, ... }, key = { id }.
 *
 * Версия события — source.lsn (позиция WAL): монотонный порядок гарантирован.
 * У снапшот-событий (op='r') LSN нет — берём 0.
 */
@Service
@RequiredArgsConstructor
public class DebeziumEventParser {

    private static final Set<String> SUPPORTED_OPS = Set.of("c", "u", "d", "r");

    private final ObjectMapper mapper;

    public Optional<CdcEvent> parse(String key, String value) {
        if (StringUtils.isBlank(value)) {
            // tombstone после DELETE — событие «записать нечего», но оно валидно
            return Optional.empty();
        }
        try {
            JsonNode root = mapper.readTree(value);
            if (!root.hasNonNull("op")) {
                throw new PayloadParseException("not a Debezium envelope: field 'op' is missing");
            }
            String op = root.get("op").asText();
            if (!SUPPORTED_OPS.contains(op)) {
                throw new PayloadParseException("unsupported op: " + op);
            }
            boolean deleted = "d".equals(op);
            JsonNode image = deleted ? root.path("before") : root.path("after");
            if (image.isMissingNode() || image.isNull()) {
                throw new PayloadParseException("no row image for op=" + op);
            }
            return Optional.of(new CdcEvent(
                    op,
                    extractId(key, image),
                    image.path("customer").asText(),
                    new BigDecimal(image.path("amount").asText()),
                    image.path("status").asText(),
                    root.path("source").path("lsn").asLong(0L),
                    deleted
            ));
        } catch (PayloadParseException e) {
            throw e;
        } catch (Exception e) {
            throw new PayloadParseException("failed to parse event: " + e.getMessage(), e);
        }
    }

    private long extractId(String key, JsonNode image) {
        if (StringUtils.isNotBlank(key)) {
            try {
                JsonNode k = mapper.readTree(key);
                if (k.has("id")) {
                    return k.get("id").asLong();
                }
            } catch (Exception ignored) {
                // ключ не JSON — возьмём id из образа строки
            }
        }
        return image.path("id").asLong(-1);
    }
}
