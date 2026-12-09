package ru.antipin.strategy.infrastructure.adapter.in.kafka;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.antipin.strategy.application.port.in.ProcessCandleUseCase;
import ru.antipin.strategy.application.port.in.RegisterServiceUseCase;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.EventEnvelope;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.MarketCandleClosedPayload;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.RegistrationResultPayload;

/**
 * Входной Kafka-адаптер: десериализует входящие события платформы и передает
 * доменные объекты во входные порты (Use Cases). Любая ошибка одного сообщения
 * логируется и не останавливает получателя.
 */
@Component
public class PlatformKafkaListener {

    private static final Logger log = LoggerFactory.getLogger(PlatformKafkaListener.class);

    private final ObjectMapper objectMapper;
    private final CandleEventMapper candleEventMapper;
    private final RegisterServiceUseCase registerServiceUseCase;
    private final ProcessCandleUseCase processCandleUseCase;

    public PlatformKafkaListener(
            ObjectMapper objectMapper,
            CandleEventMapper candleEventMapper,
            RegisterServiceUseCase registerServiceUseCase,
            ProcessCandleUseCase processCandleUseCase
    ) {
        this.objectMapper = objectMapper;
        this.candleEventMapper = candleEventMapper;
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
            processCandleUseCase.processCandle(candleEventMapper.toDomain(envelope), startNanos);
        } catch (Exception e) {
            log.warn("Некорректное сообщение свечи отклонено (слушатель продолжает работу): {}", e.getMessage());
        }
    }
}
