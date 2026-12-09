package ru.antipin.strategy.infrastructure.adapter.in.kafka;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.antipin.strategy.application.port.in.ProcessCandleUseCase;
import ru.antipin.strategy.application.port.in.RegisterServiceUseCase;
import ru.antipin.strategy.domain.model.Candle;
import ru.antipin.strategy.domain.model.SessionPhase;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.EventEnvelope;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.InstrumentPayload;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.MarketCandleClosedPayload;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.RegistrationResultPayload;

/**
 * Входной Kafka-адаптер: десериализует входящие события платформы, проверяет транспортный конверт
 * и передает доменные объекты во входные порты (Use Cases).
 */
@Component
public class PlatformKafkaListener {

    private static final Logger log = LoggerFactory.getLogger(PlatformKafkaListener.class);

    private final ObjectMapper objectMapper;
    private final RegisterServiceUseCase registerServiceUseCase;
    private final ProcessCandleUseCase processCandleUseCase;

    public PlatformKafkaListener(
            ObjectMapper objectMapper,
            RegisterServiceUseCase registerServiceUseCase,
            ProcessCandleUseCase processCandleUseCase
    ) {
        this.objectMapper = objectMapper;
        this.registerServiceUseCase = registerServiceUseCase;
        this.processCandleUseCase = processCandleUseCase;
    }

    @KafkaListener(topics = "${app.kafka.topics.registration-result}")
    public void onRegistrationResult(String message) {
        try {
            EventEnvelope<RegistrationResultPayload> envelope = objectMapper.readValue(
                    message,
                    new TypeReference<>() {}
            );
            RegistrationResultPayload payload = envelope.payload();
            if (payload == null) {
                return;
            }
            registerServiceUseCase.handleRegistrationResult(
                    payload.accountId(),
                    payload.status(),
                    payload.serviceName(),
                    payload.reason()
            );
        } catch (Exception e) {
            log.warn("Не удалось разобрать сообщение результата регистрации: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "${app.kafka.topics.candles}")
    public void onCandleClosed(String message) {
        long startNanos = System.nanoTime();
        try {
            EventEnvelope<MarketCandleClosedPayload> envelope = objectMapper.readValue(
                    message,
                    new TypeReference<>() {}
            );
            Candle candle = mapToDomainCandle(envelope);
            processCandleUseCase.processCandle(candle, startNanos);
        } catch (Exception e) {
            log.warn("Некорректное сообщение свечи отклонено (слушатель продолжает работу): {}", e.getMessage());
        }
    }

    private Candle mapToDomainCandle(EventEnvelope<MarketCandleClosedPayload> envelope) {
        if (envelope == null) {
            throw new IllegalArgumentException("Общая обертка события отсутствует");
        }
        if (!"market.candle.closed".equals(envelope.eventType())) {
            throw new IllegalArgumentException("Неожиданный eventType: " + envelope.eventType());
        }
        if (!"1.0".equals(envelope.schemaVersion())) {
            throw new IllegalArgumentException("Неподдерживаемая schemaVersion: " + envelope.schemaVersion());
        }
        if (envelope.occurredAt() == null || envelope.occurredAt().isBlank()) {
            throw new IllegalArgumentException("Отсутствует обязательное поле: occurredAt");
        }
        if (envelope.producer() == null || envelope.producer().isBlank()) {
            throw new IllegalArgumentException("Отсутствует обязательное поле: producer");
        }
        MarketCandleClosedPayload payload = envelope.payload();
        if (payload == null) {
            throw new IllegalArgumentException("payload свечи отсутствует");
        }
        InstrumentPayload instrument = payload.instrument();
        if (instrument == null) {
            throw new IllegalArgumentException("payload.instrument отсутствует");
        }
        if (instrument.lotSize() == null) {
            throw new IllegalArgumentException("payload.instrument.lotSize должен быть > 0");
        }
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
}
