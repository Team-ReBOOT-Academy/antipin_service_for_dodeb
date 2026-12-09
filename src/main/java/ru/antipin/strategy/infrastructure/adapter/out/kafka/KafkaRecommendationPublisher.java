package ru.antipin.strategy.infrastructure.adapter.out.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ru.antipin.strategy.application.config.StrategySettings;
import ru.antipin.strategy.application.port.out.RecommendationPublisherPort;
import ru.antipin.strategy.domain.model.Recommendation;
import ru.antipin.strategy.infrastructure.adapter.kafka.KafkaEventTypes;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.EventEnvelope;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.RecommendationCreatedPayload;

/**
 * Выходной Kafka-адаптер для публикации торговых рекомендаций.
 */
@Component
public class KafkaRecommendationPublisher implements RecommendationPublisherPort {

    private static final Logger log = LoggerFactory.getLogger(KafkaRecommendationPublisher.class);
    private static final String EVENT_TYPE = KafkaEventTypes.RECOMMENDATION_CREATED;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final StrategySettings settings;
    private final String recommendationsTopic;

    public KafkaRecommendationPublisher(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            StrategySettings settings,
            @Value("${app.kafka.topics.recommendations}") String recommendationsTopic
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.settings = settings;
        this.recommendationsTopic = recommendationsTopic;
    }

    @Override
    public void publish(Recommendation recommendation, Runnable onSuccess) {
        try {
            RecommendationCreatedPayload payload = new RecommendationCreatedPayload(
                    recommendation.recommendationId(),
                    recommendation.sourceEventId(),
                    recommendation.runId(),
                    settings.secretKey(),
                    settings.strategyId(),
                    settings.accountId(),
                    settings.groupId(),
                    recommendation.instrument(),
                    recommendation.sequenceNumber(),
                    recommendation.signal().name(),
                    recommendation.confidence(),
                    recommendation.suggestedQuantity(),
                    recommendation.dataQuality(),
                    recommendation.reason(),
                    recommendation.processingTimeMs(),
                    recommendation.metadata()
            );

            EventEnvelope<RecommendationCreatedPayload> envelope = EventEnvelope.create(
                    EVENT_TYPE,
                    recommendation.correlationId(),
                    recommendation.causationId(),
                    settings.serviceName(),
                    payload
            );

            String json = objectMapper.writeValueAsString(envelope);
            kafkaTemplate.send(recommendationsTopic, settings.accountId(), json)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("Ошибка доставки рекомендации [{} seq={}] в Kafka: {}",
                                    recommendation.instrument(), recommendation.sequenceNumber(), ex.getMessage());
                        } else {
                            if (onSuccess != null) {
                                onSuccess.run();
                            }
                            log.info("Отправлена рекомендация [{}]: runId={}, seq={}, signal={}, id={}, timeMs={}",
                                    recommendation.instrument(),
                                    recommendation.runId(),
                                    recommendation.sequenceNumber(),
                                    recommendation.signal(),
                                    recommendation.recommendationId(),
                                    recommendation.processingTimeMs());
                        }
                    });
        } catch (Exception e) {
            log.error("Ошибка сериализации рекомендации [{} seq={}]: {}",
                    recommendation.instrument(), recommendation.sequenceNumber(), e.getMessage());
        }
    }
}
