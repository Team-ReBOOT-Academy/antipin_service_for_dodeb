package ru.antipin.strategy.infrastructure.adapter.out.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ru.antipin.strategy.application.config.StrategySettings;
import ru.antipin.strategy.application.port.out.RegistrationGatewayPort;
import ru.antipin.strategy.infrastructure.adapter.kafka.KafkaEventTypes;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.EventEnvelope;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.RegistrationRequestPayload;

/**
 * Выходной Kafka-адаптер для отправки запроса регистрации сервиса.
 */
@Component
public class KafkaRegistrationGateway implements RegistrationGatewayPort {

    private static final Logger log = LoggerFactory.getLogger(KafkaRegistrationGateway.class);
    private static final String EVENT_TYPE = KafkaEventTypes.REGISTRATION_REQUEST;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String registrationTopic;

    public KafkaRegistrationGateway(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${app.kafka.topics.registration-request}") String registrationTopic
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.registrationTopic = registrationTopic;
    }

    @Override
    public void sendRegistrationRequest(StrategySettings settings) {
        try {
            RegistrationRequestPayload payload = new RegistrationRequestPayload(
                    settings.secretKey(),
                    settings.accountId(),
                    settings.accountName(),
                    settings.groupId(),
                    settings.strategyId(),
                    settings.strategyName(),
                    settings.serviceName(),
                    "RSI Reversal Strategy service"
            );
            EventEnvelope<RegistrationRequestPayload> envelope = EventEnvelope.create(
                    EVENT_TYPE,
                    "reg-" + settings.accountId(),
                    null,
                    settings.serviceName(),
                    payload
            );
            String jsonMessage = objectMapper.writeValueAsString(envelope);
            kafkaTemplate.send(registrationTopic, settings.accountId(), jsonMessage);
            log.info("Запрос регистрации успешно отправлен в топик '{}' для сервиса {}",
                    registrationTopic, settings.serviceName());
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Не удалось сериализовать запрос регистрации", e);
        }
    }
}
