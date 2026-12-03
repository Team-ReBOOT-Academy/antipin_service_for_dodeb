package ru.antipin.strategy.service;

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
import ru.antipin.strategy.dto.ServiceHeartbeatPayload;
import ru.antipin.strategy.event.EventEnvelope;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class HeartbeatServiceTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private ObjectMapper objectMapper;
    private HeartbeatService heartbeatService;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper()
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

        heartbeatService = new HeartbeatService(
                kafkaTemplate,
                objectMapper,
                "account.service.heartbeat",
                "test-secret-key",
                "antipin-aa",
                "МПБ-401",
                "rsi-reversal",
                "antipin_service_for_dodeb",
                "1.0.0"
        );
    }

    @Test
    void shouldPublishHeartbeatWithUniqueInstanceIdAndCounters() throws Exception {
        CompletableFuture<SendResult<String, String>> future = CompletableFuture.completedFuture(null);
        when(kafkaTemplate.send(eq("account.service.heartbeat"), eq("antipin-aa"), anyString()))
                .thenReturn(future);

        heartbeatService.recordProcessedCandle(10L);
        heartbeatService.recordProcessedCandle(11L);
        heartbeatService.incrementPublishedRecommendations();

        heartbeatService.sendHeartbeat();

        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate, times(1)).send(eq("account.service.heartbeat"), eq("antipin-aa"), jsonCaptor.capture());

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
        assertEquals(heartbeatService.getInstanceId(), payload.instanceId());
        assertFalse(payload.instanceId().isBlank());
        assertEquals(2L, payload.processedCandles());
        assertEquals(1L, payload.publishedRecommendations());
        assertEquals(11L, payload.lastProcessedSequenceNumber());
        assertEquals("1.0.0", payload.metadata().get("appVersion"));
    }

    @Test
    void shouldGenerateUniqueInstanceIdPerServiceInstance() {
        HeartbeatService secondInstance = new HeartbeatService(
                kafkaTemplate,
                objectMapper,
                "account.service.heartbeat",
                "test-secret-key",
                "antipin-aa",
                "МПБ-401",
                "rsi-reversal",
                "antipin_service_for_dodeb",
                "1.0.0"
        );

        assertNotEquals(heartbeatService.getInstanceId(), secondInstance.getInstanceId());
    }
}
