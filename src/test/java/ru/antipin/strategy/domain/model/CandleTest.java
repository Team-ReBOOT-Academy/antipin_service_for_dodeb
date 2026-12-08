package ru.antipin.strategy.domain.model;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;

class CandleTest {

    @Test
    void shouldCreateValidCandleAndParsePositivePrice() {
        BigDecimal price = Candle.parsePositivePrice("281.40", "payload.close");
        Candle candle = new Candle(
                "evt-1", "corr-1", "run-42", "market",
                "SBER", "RUB", 10, "1m", 51L,
                "2026-09-24T08:15:00Z",
                new BigDecimal("281.10"), new BigDecimal("281.80"),
                new BigDecimal("280.90"), price, 150000L, false
        );

        assertEquals("SBER", candle.ticker());
        assertEquals(51L, candle.sequenceNumber());
        assertEquals(new BigDecimal("281.40"), candle.close());
    }

    @Test
    void shouldRejectInvalidInvariants() {
        assertThrows(IllegalArgumentException.class, () -> Candle.parsePositivePrice("invalid-price", "payload.close"));
        assertThrows(IllegalArgumentException.class, () -> Candle.parsePositivePrice("-5.0", "payload.close"));

        assertThrows(IllegalArgumentException.class, () -> new Candle(
                "evt-1", "corr-1", " ", "market",
                "SBER", "RUB", 10, "1m", 1L,
                "2026-09-24T08:15:00Z",
                BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN, 100L, false
        ));

        assertThrows(IllegalArgumentException.class, () -> new Candle(
                "evt-1", "corr-1", "run-42", "market",
                "SBER", "RUB", 10, "1m", 0L,
                "2026-09-24T08:15:00Z",
                BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN, 100L, false
        ));
    }
}
