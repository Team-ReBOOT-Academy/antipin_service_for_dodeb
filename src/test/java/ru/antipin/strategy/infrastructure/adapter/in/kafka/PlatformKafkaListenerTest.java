package ru.antipin.strategy.infrastructure.adapter.in.kafka;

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
import ru.antipin.strategy.application.usecase.ProcessCandleInteractor;
import ru.antipin.strategy.application.usecase.RegisterServiceInteractor;
import ru.antipin.strategy.domain.strategy.RsiReversalEngine;
import ru.antipin.strategy.domain.strategy.RsiStrategyParameters;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.EventEnvelope;
import ru.antipin.strategy.infrastructure.adapter.kafka.dto.RecommendationCreatedPayload;
import ru.antipin.strategy.infrastructure.adapter.out.kafka.KafkaRecommendationPublisher;
import ru.antipin.strategy.infrastructure.adapter.out.kafka.KafkaRegistrationGateway;
import ru.antipin.strategy.infrastructure.adapter.out.persistence.InMemoryStrategyStateRepository;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PlatformKafkaListenerTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private ObjectMapper objectMapper;
    private ServiceRuntimeState runtimeState;
    private PlatformKafkaListener listener;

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
        KafkaRecommendationPublisher recommendationPublisher = new KafkaRecommendationPublisher(
                kafkaTemplate,
                objectMapper,
                settings,
                "strategy.recommendation.created"
        );
        KafkaRegistrationGateway registrationGateway = new KafkaRegistrationGateway(
                kafkaTemplate,
                objectMapper,
                "account.registration.request"
        );

        listener = new PlatformKafkaListener(
                objectMapper,
                new CandleEventMapper(),
                new RegisterServiceInteractor(settings, runtimeState, registrationGateway),
                new ProcessCandleInteractor(
                        runtimeState,
                        new InMemoryStrategyStateRepository(),
                        new RsiReversalEngine(),
                        RsiStrategyParameters.defaults(),
                        recommendationPublisher
                )
        );
    }

    @Test
    void shouldPublishHoldRecommendationForValidCandleSample() throws Exception {
        String registrationOkJson = """
                {
                  "eventId": "reg-res-1",
                  "eventType": "account.registration.result",
                  "schemaVersion": "1.0",
                  "occurredAt": "2026-09-24T08:00:01Z",
                  "correlationId": "reg-antipin-aa",
                  "causationId": "reg-req-1",
                  "producer": "registration-service",
                  "payload": {
                    "secretKey": "test-secret-key",
                    "accountId": "antipin-aa",
                    "groupId": "МПБ-401",
                    "strategyId": "rsi-reversal",
                    "serviceName": "antipin_service_for_dodeb",
                    "status": "REGISTERED",
                    "reason": "Account service has been registered."
                  }
                }
                """;
        listener.onRegistrationResult(registrationOkJson);
        assertTrue(runtimeState.isRegistered());

        CompletableFuture<SendResult<String, String>> future = CompletableFuture.completedFuture(null);
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(future);

        String sampleCandleJson = loadSampleCandle();
        assertDoesNotThrow(() -> listener.onCandleClosed(sampleCandleJson));

        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate, times(1))
                .send(eq("strategy.recommendation.created"), eq("antipin-aa"), jsonCaptor.capture());

        EventEnvelope<RecommendationCreatedPayload> sentEnvelope = objectMapper.readValue(
                jsonCaptor.getValue(),
                new TypeReference<>() {}
        );
        assertEquals("strategy.recommendation.created", sentEnvelope.eventType());
        assertEquals("run-42-SBER-000051", sentEnvelope.correlationId());
        assertEquals("8b72c40f-1172-4fb4-9878-174c9bc72264", sentEnvelope.causationId());
        assertEquals("antipin_service_for_dodeb", sentEnvelope.producer());

        RecommendationCreatedPayload payload = sentEnvelope.payload();
        assertEquals("8b72c40f-1172-4fb4-9878-174c9bc72264", payload.sourceEventId());
        assertEquals("run-42", payload.runId());
        assertEquals("SBER", payload.instrument());
        assertEquals(51L, payload.sequenceNumber());
        assertEquals("HOLD", payload.signal());
        assertEquals(0.0, payload.confidence());
        assertEquals(0, payload.suggestedQuantity());
        assertEquals("МПБ-401", payload.groupId());
        assertEquals("test-secret-key", payload.secretKey());
    }

    @Test
    void shouldNotPublishWhenRegistrationRejected() throws Exception {
        String registrationRejectedJson = """
                {
                  "eventId": "reg-res-2",
                  "eventType": "account.registration.result",
                  "schemaVersion": "1.0",
                  "occurredAt": "2026-09-24T08:00:01Z",
                  "correlationId": "reg-antipin-aa",
                  "causationId": "reg-req-1",
                  "producer": "registration-service",
                  "payload": {
                    "secretKey": "bad-key",
                    "accountId": "antipin-aa",
                    "groupId": "МПБ-401",
                    "strategyId": "rsi-reversal",
                    "serviceName": "antipin_service_for_dodeb",
                    "status": "REJECTED",
                    "reason": "Invalid secretKey"
                  }
                }
                """;
        listener.onRegistrationResult(registrationRejectedJson);
        assertFalse(runtimeState.isRegistered());
        assertTrue(runtimeState.isRegistrationRejected());

        assertDoesNotThrow(() -> listener.onCandleClosed(loadSampleCandle()));
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    void shouldContinueProcessingValidCandleAfterBadCandles() throws Exception {
        listener.onRegistrationResult("""
                {
                  "eventId": "reg-res-3",
                  "eventType": "account.registration.result",
                  "schemaVersion": "1.0",
                  "occurredAt": "2026-09-24T08:00:01Z",
                  "correlationId": "reg-antipin-aa",
                  "causationId": "reg-req-1",
                  "producer": "registration-service",
                  "payload": {
                    "secretKey": "test-secret-key",
                    "accountId": "antipin-aa",
                    "groupId": "МПБ-401",
                    "strategyId": "rsi-reversal",
                    "serviceName": "antipin_service_for_dodeb",
                    "status": "REGISTERED",
                    "reason": "Account service has been registered."
                  }
                }
                """);

        assertDoesNotThrow(() -> listener.onCandleClosed(null));
        assertDoesNotThrow(() -> listener.onCandleClosed(""));
        assertDoesNotThrow(() -> listener.onCandleClosed("{broken json"));
        assertDoesNotThrow(() -> listener.onCandleClosed("""
                {
                  "eventId": "bad-evt-type",
                  "eventType": "unknown.event",
                  "schemaVersion": "1.0",
                  "occurredAt": "2026-09-24T08:15:01Z",
                  "correlationId": "corr-bad-1",
                  "producer": "loader",
                  "payload": {}
                }
                """));
        assertDoesNotThrow(() -> listener.onCandleClosed("""
                {
                  "eventId": "bad-candle-missing-fields",
                  "eventType": "market.candle.closed",
                  "schemaVersion": "1.0",
                  "occurredAt": "2026-09-24T08:15:01Z",
                  "correlationId": "corr-bad-2",
                  "producer": "loader",
                  "payload": {
                    "runId": "run-42",
                    "groupId": "market",
                    "sequenceNumber": 1,
                    "open": "281.10",
                    "high": "281.80",
                    "low": "280.90",
                    "volume": 100
                  }
                }
                """));
        assertDoesNotThrow(() -> listener.onCandleClosed("""
                {
                  "eventId": "bad-candle-nan-price",
                  "eventType": "market.candle.closed",
                  "schemaVersion": "1.0",
                  "occurredAt": "2026-09-24T08:15:01Z",
                  "correlationId": "corr-bad-3",
                  "producer": "loader",
                  "payload": {
                    "runId": "run-42",
                    "groupId": "market",
                    "instrument": {"ticker": "SBER", "currency": "RUB", "lotSize": 10},
                    "timeframe": "1m",
                    "sequenceNumber": 2,
                    "candleTime": "2026-09-24T08:15:00Z",
                    "open": "281.10",
                    "high": "281.80",
                    "low": "280.90",
                    "close": "NOT_A_NUMBER",
                    "volume": 100,
                    "isWarmup": false
                  }
                }
                """));

        verifyNoInteractions(kafkaTemplate);

        CompletableFuture<SendResult<String, String>> future = CompletableFuture.completedFuture(null);
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(future);

        assertDoesNotThrow(() -> listener.onCandleClosed(loadSampleCandle()));
        verify(kafkaTemplate, times(1))
                .send(eq("strategy.recommendation.created"), eq("antipin-aa"), anyString());
    }

    private String loadSampleCandle() throws Exception {
        try (InputStream is = getClass().getResourceAsStream("/sample-candle-closed-event.json")) {
            assertNotNull(is);
            return new String(is.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
