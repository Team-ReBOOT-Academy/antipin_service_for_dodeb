package ru.antipin.strategy.application.usecase;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.antipin.strategy.application.port.out.RecommendationPublisherPort;
import ru.antipin.strategy.application.state.ServiceRuntimeState;
import ru.antipin.strategy.domain.model.Candle;
import ru.antipin.strategy.domain.model.Recommendation;
import ru.antipin.strategy.domain.model.TradingSignal;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class ProcessCandleInteractorTest {

    private ServiceRuntimeState runtimeState;
    private List<Recommendation> published;
    private ProcessCandleInteractor interactor;

    @BeforeEach
    void setUp() {
        runtimeState = new ServiceRuntimeState();
        published = new ArrayList<>();
        RecommendationPublisherPort publisherPort = (recommendation, onSuccess) -> {
            published.add(recommendation);
            if (onSuccess != null) {
                onSuccess.run();
            }
        };
        interactor = new ProcessCandleInteractor(runtimeState, publisherPort);
    }

    @Test
    void shouldCreateAndPublishHoldRecommendationWhenRegistered() {
        runtimeState.markRegistered();
        Candle candle = sampleCandle();

        Recommendation result = interactor.processCandle(candle, System.nanoTime());

        assertDoesNotThrow(() -> UUID.fromString(result.recommendationId()));
        assertEquals("evt-51", result.sourceEventId());
        assertEquals("run-42-SBER-000051", result.correlationId());
        assertEquals("evt-51", result.causationId());
        assertEquals("run-42", result.runId());
        assertEquals("SBER", result.instrument());
        assertEquals(51L, result.sequenceNumber());
        assertEquals(TradingSignal.HOLD, result.signal());
        assertEquals(0.0, result.confidence());
        assertEquals(0, result.suggestedQuantity());
        assertEquals("OK", result.dataQuality());
        assertEquals(1, published.size());
        assertEquals(1L, runtimeState.getProcessedCandles());
        assertEquals(1L, runtimeState.getPublishedRecommendations());
        assertEquals(51L, runtimeState.getLastProcessedSequenceNumber());
    }

    @Test
    void shouldSkipPublishingWhenRegistrationRejected() {
        runtimeState.markRejected();
        Candle candle = sampleCandle();

        interactor.processCandle(candle, System.nanoTime());

        assertTrue(published.isEmpty());
        assertEquals(1L, runtimeState.getProcessedCandles());
        assertEquals(0L, runtimeState.getPublishedRecommendations());
    }

    private Candle sampleCandle() {
        return new Candle(
                "evt-51", "run-42-SBER-000051", "run-42", "market",
                "SBER", "RUB", 10, "1m", 51L,
                "2026-09-24T08:15:00Z",
                new BigDecimal("281.10"), new BigDecimal("281.80"),
                new BigDecimal("280.90"), new BigDecimal("281.40"),
                150000L, false
        );
    }
}
