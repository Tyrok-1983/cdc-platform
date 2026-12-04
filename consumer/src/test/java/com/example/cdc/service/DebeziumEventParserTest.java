package com.example.cdc.service;

import com.example.cdc.model.CdcEvent;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DebeziumEventParserTest {

    private final DebeziumEventParser parser = new DebeziumEventParser(new com.fasterxml.jackson.databind.ObjectMapper());

    private static final String KEY = "{\"id\": 3}";

    @Test
    void parsesCreateEvent() {
        String value = """
                {"before": null,
                 "after": {"id": 3, "customer": "Ivan", "amount": 150.50, "status": "PAID"},
                 "source": {"ts_ms": 1700000000123},
                 "op": "c"}
                """;
        Optional<CdcEvent> event = parser.parse(KEY, value);

        assertThat(event).isPresent();
        CdcEvent e = event.get();
        assertThat(e.op()).isEqualTo("c");
        assertThat(e.id()).isEqualTo(3L);
        assertThat(e.customer()).isEqualTo("Ivan");
        assertThat(e.amount()).isEqualByComparingTo(new BigDecimal("150.50"));
        assertThat(e.status()).isEqualTo("PAID");
        assertThat(e.sourceTsMs()).isEqualTo(1700000000123L);
    }

    @Test
    void parsesUpdateEvent() {
        String value = """
                {"before": {"id": 3, "customer": "Ivan", "amount": 150.50, "status": "PAID"},
                 "after": {"id": 3, "customer": "Ivan", "amount": 200.00, "status": "SHIPPED"},
                 "source": {"ts_ms": 1700000000456},
                 "op": "u"}
                """;
        Optional<CdcEvent> e = parser.parse(KEY, value);
        assertThat(e).isPresent();
        assertThat(e.get().amount()).isEqualByComparingTo(new BigDecimal("200.00"));
        assertThat(e.get().status()).isEqualTo("SHIPPED");
    }

    @Test
    void deleteEventUsesBeforeImage() {
        String value = """
                {"before": {"id": 3, "customer": "Ivan", "amount": 150.50, "status": "PAID"},
                 "after": null,
                 "source": {"ts_ms": 1700000000789},
                 "op": "d"}
                """;
        Optional<CdcEvent> e = parser.parse(KEY, value);
        assertThat(e).isPresent();
        assertThat(e.get().op()).isEqualTo("d");
        assertThat(e.get().id()).isEqualTo(3L);
    }

    @Test
    void parsesSnapshotReadEvent() {
        String value = """
                {"before": null,
                 "after": {"id": 1, "customer": "Ann", "amount": 10.00, "status": "NEW"},
                 "source": {"ts_ms": 1700000000000},
                 "op": "r"}
                """;
        assertThat(parser.parse(KEY, value)).isPresent();
    }

    @Test
    void tombstoneYieldsEmpty() {
        assertThat(parser.parse(KEY, null)).isEmpty();
        assertThat(parser.parse(KEY, "")).isEmpty();
    }

    @Test
    void malformedValueIsPoison() {
        assertThatThrownBy(() -> parser.parse(KEY, "not-a-json"))
                .isInstanceOf(PayloadParseException.class);
    }

    @Test
    void nonDebeziumJsonIsPoison() {
        assertThatThrownBy(() -> parser.parse(KEY, "{\"hello\": \"world\"}"))
                .isInstanceOf(PayloadParseException.class);
    }

    @Test
    void missingImageIsPoison() {
        String value = "{\"source\": {\"ts_ms\": 1}, \"op\": \"c\"}";
        assertThatThrownBy(() -> parser.parse(KEY, value))
                .isInstanceOf(PayloadParseException.class);
    }
}
