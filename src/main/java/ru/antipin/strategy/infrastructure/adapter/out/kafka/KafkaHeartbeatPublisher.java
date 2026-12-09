package ru.antipin.strategy.infrastructure.adapter.out.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ru.antipin.strategy.application.config.StrategySettings;
import ru.antipin.strategy.application.port.out.HeartbeatPublisherPort;
import ru.antipin.strategy.domain.model.ServiceHeartbeat;
import ru.antipin.strategy.infrastructure.adapter.kafka.KafkaEventTypes;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.EventEnvelope;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.ServiceHeartbeatPayload;

/**
 * Выходной Kafka-адаптер для публикации периодического сигнала состояния (Heartbeat).
 */
@Component
public class KafkaHeartbeatPublisher implements HeartbeatPublisherPort {

    private static final Logger log = LoggerFactory.getLogger(KafkaHeartbeatPublisher.class);
    private static final String EVENT_TYPE = KafkaEventTypes.SERVICE_HEARTBEAT;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final StrategySettings settings;
    private final String heartbeatTopic;

    public KafkaHeartbeatPublisher(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            StrategySettings settings,
            @Value("${app.kafka.topics.heartbeat}") String heartbeatTopic
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.settings = settings;
        this.heartbeatTopic = heartbeatTopic;
    }

    @Override
    public void publish(ServiceHeartbeat heartbeat) {
        try {
            ServiceHeartbeatPayload payload = new ServiceHeartbeatPayload(
                    settings.secretKey(),
                    settings.accountId(),
                    settings.groupId(),
                    settings.strategyId(),
                    settings.serviceName(),
                    heartbeat.instanceId(),
                    heartbeat.status(),
                    heartbeat.startedAt(),
                    heartbeat.sentAt(),
                    heartbeat.processedCandles(),
                    heartbeat.publishedRecommendations(),
                    heartbeat.lastProcessedSequenceNumber(),
                    heartbeat.metadata()
            );

            EventEnvelope<ServiceHeartbeatPayload> envelope = EventEnvelope.create(
                    EVENT_TYPE,
                    "hb-" + settings.accountId(),
                    null,
                    settings.serviceName(),
                    payload
            );

            String json = objectMapper.writeValueAsString(envelope);
            kafkaTemplate.send(heartbeatTopic, settings.accountId(), json)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.warn("Не удалось доставить heartbeat в Kafka: {}", ex.getMessage());
                        } else {
                            log.debug("Heartbeat отправлен: instanceId={}, status={}, candles={}, recs={}, lastSeq={}",
                                    heartbeat.instanceId(), heartbeat.status(),
                                    heartbeat.processedCandles(), heartbeat.publishedRecommendations(),
                                    heartbeat.lastProcessedSequenceNumber());
                        }
                    });
        } catch (Exception e) {
            log.warn("Ошибка при сериализации/отправке heartbeat (сервис продолжает работу): {}", e.getMessage());
        }
    }
}
