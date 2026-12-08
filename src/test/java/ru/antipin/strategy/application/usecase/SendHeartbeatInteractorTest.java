package ru.antipin.strategy.application.usecase;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import ru.antipin.strategy.application.config.StrategySettings;
import ru.antipin.strategy.application.state.ServiceRuntimeState;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.EventEnvelope;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.ServiceHeartbeatPayload;
import ru.antipin.strategy.infrastructure.adapter.out.kafka.KafkaHeartbeatPublisher;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class SendHeartbeatInteractorTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private ObjectMapper objectMapper;
    private ServiceRuntimeState runtimeState;
    private SendHeartbeatInteractor interactor;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper()
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

        StrategySettings settings = new StrategySettings(
                "test-secret-key",
                "antipin-aa",
                "Антипин Александр",
                "МПБ-401",
                "rsi-reversal",
                "RSI Reversal Strategy",
                "antipin_service_for_dodeb",
                "1.0.0"
        );

        runtimeState = new ServiceRuntimeState();
        KafkaHeartbeatPublisher publisher = new KafkaHeartbeatPublisher(
                kafkaTemplate,
                objectMapper,
                settings,
                "account.service.heartbeat"
        );
        interactor = new SendHeartbeatInteractor(settings, runtimeState, publisher);
    }

    @Test
    void shouldPublishChapter6CompliantHeartbeatWithCounters() throws Exception {
        CompletableFuture<SendResult<String, String>> future = CompletableFuture.completedFuture(null);
        when(kafkaTemplate.send(eq("account.service.heartbeat"), eq("antipin-aa"), anyString()))
                .thenReturn(future);

        runtimeState.recordProcessedCandle(10L);
        runtimeState.recordProcessedCandle(11L);
        runtimeState.incrementPublishedRecommendations();

        interactor.sendHeartbeat();

        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate, times(1))
                .send(eq("account.service.heartbeat"), eq("antipin-aa"), jsonCaptor.capture());

        EventEnvelope<ServiceHeartbeatPayload> envelope = objectMapper.readValue(
                jsonCaptor.getValue(),
                new TypeReference<>() {}
        );

        assertEquals("account.service.heartbeat", envelope.eventType());
        assertEquals("1.0", envelope.schemaVersion());
        assertEquals("antipin_service_for_dodeb", envelope.producer());

        ServiceHeartbeatPayload payload = envelope.payload();
        assertNotNull(payload);
        assertEquals("test-secret-key", payload.secretKey());
        assertEquals("antipin-aa", payload.accountId());
        assertEquals("МПБ-401", payload.groupId());
        assertEquals("rsi-reversal", payload.strategyId());
        assertEquals("antipin_service_for_dodeb", payload.serviceName());
        assertEquals("UP", payload.status());
        assertNotNull(payload.startedAt());
        assertNotNull(payload.sentAt());
        assertEquals(runtimeState.getInstanceId(), payload.instanceId());
        assertFalse(payload.instanceId().isBlank());
        assertEquals(2L, payload.processedCandles());
        assertEquals(1L, payload.publishedRecommendations());
        assertEquals(11L, payload.lastProcessedSequenceNumber());
        assertEquals("1.0.0", payload.metadata().get("appVersion"));
    }

    @Test
    void shouldGenerateUniqueInstanceIdPerRuntimeState() {
        ServiceRuntimeState secondState = new ServiceRuntimeState();
        assertNotEquals(runtimeState.getInstanceId(), secondState.getInstanceId());
    }
}
