package ru.antipin.strategy.domain.model;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeParseException;

/**
 * Доменная модель закрытой рыночной свечи.
 * Гарантирует валидность всех обязательных полей и разрешает tradingDate/sessionPhase.
 */
public record Candle(
        String eventId,
        String correlationId,
        String runId,
        String marketGroupId,
        String ticker,
        String currency,
        int lotSize,
        String timeframe,
        long sequenceNumber,
        String candleTime,
        String tradingDate,
        SessionPhase sessionPhase,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        long volume,
        boolean warmup
) {
    private static final ZoneId MARKET_TIMEZONE = ZoneId.of("Europe/Moscow");

    public Candle {
        requireNonBlank(eventId, "eventId");
        requireNonBlank(correlationId, "correlationId");
        requireNonBlank(runId, "payload.runId");
        requireNonBlank(marketGroupId, "payload.groupId");
        requireNonBlank(ticker, "payload.instrument.ticker");
        requireNonBlank(currency, "payload.instrument.currency");
        if (lotSize <= 0) {
            throw new IllegalArgumentException("payload.instrument.lotSize должен быть > 0");
        }
        requireNonBlank(timeframe, "payload.timeframe");
        if (sequenceNumber < 1) {
            throw new IllegalArgumentException("payload.sequenceNumber должен быть >= 1");
        }
        requireNonBlank(candleTime, "payload.candleTime");
        requirePositive(open, "payload.open");
        requirePositive(high, "payload.high");
        requirePositive(low, "payload.low");
        requirePositive(close, "payload.close");
        if (volume < 0) {
            throw new IllegalArgumentException("payload.volume должен быть >= 0");
        }

        tradingDate = resolveTradingDate(tradingDate, candleTime);
        sessionPhase = sessionPhase != null ? sessionPhase : SessionPhase.UNSPECIFIED;
    }

    public static BigDecimal parsePositivePrice(String value, String fieldName) {
        requireNonBlank(value, fieldName);
        try {
            BigDecimal parsed = new BigDecimal(value);
            requirePositive(parsed, fieldName);
            return parsed;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Некорректный формат числа в поле: " + fieldName);
        }
    }

    private static String resolveTradingDate(String explicitTradingDate, String candleTime) {
        if (explicitTradingDate != null && !explicitTradingDate.isBlank()) {
            return explicitTradingDate.trim();
        }
        Instant instant = parseCandleInstant(candleTime);
        return LocalDate.ofInstant(instant, MARKET_TIMEZONE).toString();
    }

    private static Instant parseCandleInstant(String candleTime) {
        try {
            return Instant.parse(candleTime.trim());
        } catch (DateTimeParseException ignored) {
            try {
                return OffsetDateTime.parse(candleTime.trim()).toInstant();
            } catch (DateTimeParseException e) {
                throw new IllegalArgumentException("Некорректный формат времени свечи candleTime: " + candleTime);
            }
        }
    }

    private static void requireNonBlank(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Отсутствует обязательное поле: " + fieldName);
        }
    }

    private static void requirePositive(BigDecimal value, String fieldName) {
        if (value == null || value.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("Цена должна быть > 0: " + fieldName);
        }
    }
}
