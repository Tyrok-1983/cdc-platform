package com.example.cdc.service;

import com.example.cdc.model.CdcEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Optional;

/**
 * Парсер Debezium-конверта (JsonConverter, schemas.enable=false):
 * value = { before, after, source, op, ts_ms, ... }, key = { id }.
 */
@Service
public class DebeziumEventParser {

    private final ObjectMapper mapper;

    public DebeziumEventParser(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public Optional<CdcEvent> parse(String key, String value) {
        if (value == null || value.isBlank()) {
            // tombstone после DELETE — событие «записать нечего», но оно валидно
            return Optional.empty();
        }
        try {
            JsonNode root = mapper.readTree(value);
            if (!root.hasNonNull("op")) {
                throw new PayloadParseException("not a Debezium envelope: field 'op' is missing");
            }
            String op = root.get("op").asText();
            if (!isSupported(op)) {
                throw new PayloadParseException("unsupported op: " + op);
            }
            JsonNode image = "d".equals(op) ? root.path("before") : root.path("after");
            if (image.isMissingNode() || image.isNull()) {
                throw new PayloadParseException("no row image for op=" + op);
            }
            return Optional.of(new CdcEvent(
                    op,
                    extractId(key, image),
                    image.path("customer").asText(),
                    new BigDecimal(image.path("amount").asText()),
                    image.path("status").asText(),
                    root.path("source").path("ts_ms").asLong(0L)
            ));
        } catch (PayloadParseException e) {
            throw e;
        } catch (Exception e) {
            throw new PayloadParseException("failed to parse event: " + e.getMessage(), e);
        }
    }

    private boolean isSupported(String op) {
        return "c".equals(op) || "u".equals(op) || "d".equals(op) || "r".equals(op);
    }

    private long extractId(String key, JsonNode image) {
        if (key != null && !key.isBlank()) {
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
