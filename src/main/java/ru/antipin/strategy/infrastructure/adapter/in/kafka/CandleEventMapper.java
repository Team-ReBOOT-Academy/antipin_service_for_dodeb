package ru.antipin.strategy.infrastructure.adapter.in.kafka;

import org.springframework.stereotype.Component;
import ru.antipin.strategy.domain.model.Candle;
import ru.antipin.strategy.domain.model.SessionPhase;
import ru.antipin.strategy.infrastructure.adapter.kafka.KafkaEventTypes;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.EventEnvelope;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.InstrumentPayload;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.MarketCandleClosedPayload;

/**
 * Anti-corruption маппер: проверяет транспортную обертку события и преобразует DTO Kafka в доменную свечу.
 * Все проверки инвариантов самой свечи выполняет конструктор {@link Candle}.
 */
@Component
public class CandleEventMapper {

    public Candle toDomain(EventEnvelope<MarketCandleClosedPayload> envelope) {
        validateEnvelope(envelope);

        MarketCandleClosedPayload payload = requirePayload(envelope);
        InstrumentPayload instrument = requireInstrument(payload);

        if (payload.sequenceNumber() == null) {
            throw new IllegalArgumentException("payload.sequenceNumber должен быть >= 1");
        }
        if (payload.volume() == null) {
            throw new IllegalArgumentException("payload.volume должен быть >= 0");
        }
        if (payload.isWarmup() == null) {
            throw new IllegalArgumentException("payload.isWarmup отсутствует");
        }

        return new Candle(
                envelope.eventId(),
                envelope.correlationId(),
                payload.runId(),
                payload.groupId(),
                instrument.ticker(),
                instrument.currency(),
                instrument.lotSize(),
                payload.timeframe(),
                payload.sequenceNumber(),
                payload.candleTime(),
                payload.tradingDate(),
                SessionPhase.fromString(payload.sessionPhase()),
                Candle.parsePositivePrice(payload.open(), "payload.open"),
                Candle.parsePositivePrice(payload.high(), "payload.high"),
                Candle.parsePositivePrice(payload.low(), "payload.low"),
                Candle.parsePositivePrice(payload.close(), "payload.close"),
                payload.volume(),
                payload.isWarmup()
        );
    }

    private void validateEnvelope(EventEnvelope<MarketCandleClosedPayload> envelope) {
        if (envelope == null) {
            throw new IllegalArgumentException("Общая обертка события отсутствует");
        }
        if (!KafkaEventTypes.MARKET_CANDLE_CLOSED.equals(envelope.eventType())) {
            throw new IllegalArgumentException("Неожиданный eventType: " + envelope.eventType());
        }
        if (!KafkaEventTypes.SCHEMA_VERSION.equals(envelope.schemaVersion())) {
            throw new IllegalArgumentException("Неподдерживаемая schemaVersion: " + envelope.schemaVersion());
        }
        requireNonBlank(envelope.occurredAt(), "occurredAt");
        requireNonBlank(envelope.producer(), "producer");
    }

    private MarketCandleClosedPayload requirePayload(EventEnvelope<MarketCandleClosedPayload> envelope) {
        if (envelope.payload() == null) {
            throw new IllegalArgumentException("payload свечи отсутствует");
        }
        return envelope.payload();
    }

    private InstrumentPayload requireInstrument(MarketCandleClosedPayload payload) {
        InstrumentPayload instrument = payload.instrument();
        if (instrument == null) {
            throw new IllegalArgumentException("payload.instrument отсутствует");
        }
        if (instrument.lotSize() == null) {
            throw new IllegalArgumentException("payload.instrument.lotSize должен быть > 0");
        }
        return instrument;
    }

    private void requireNonBlank(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Отсутствует обязательное поле: " + fieldName);
        }
    }
}
