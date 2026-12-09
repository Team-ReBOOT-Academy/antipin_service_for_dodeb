package ru.antipin.strategy.application.usecase;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.antipin.strategy.application.port.out.RecommendationPublisherPort;
import ru.antipin.strategy.application.state.ServiceRuntimeState;
import ru.antipin.strategy.domain.model.Candle;
import ru.antipin.strategy.domain.model.Recommendation;
import ru.antipin.strategy.domain.model.SessionPhase;
import ru.antipin.strategy.domain.model.TradingSignal;
import ru.antipin.strategy.domain.strategy.RsiReversalEngine;
import ru.antipin.strategy.domain.strategy.RsiStrategyParameters;
import ru.antipin.strategy.infrastructure.adapter.out.persistence.InMemoryStrategyStateRepository;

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
        interactor = new ProcessCandleInteractor(
                runtimeState,
                new InMemoryStrategyStateRepository(),
                new RsiReversalEngine(),
                RsiStrategyParameters.defaults(),
                publisherPort
        );
    }

    @Test
    void shouldCreateAndPublishWarmupHoldRecommendationWhenRegistered() {
        runtimeState.markRegistered();
        Candle candle = sampleCandle(1L, "281.40", "2026-09-24");

        Recommendation result = interactor.processCandle(candle, System.nanoTime());

        assertDoesNotThrow(() -> UUID.fromString(result.recommendationId()));
        assertEquals("evt-run-42-SBER-1", result.sourceEventId());
        assertEquals("run-42-SBER-000001", result.correlationId());
        assertEquals("evt-run-42-SBER-1", result.causationId());
        assertEquals("run-42", result.runId());
        assertEquals("SBER", result.instrument());
        assertEquals(1L, result.sequenceNumber());
        assertEquals(TradingSignal.HOLD, result.signal());
        assertEquals(0.0, result.confidence());
        assertEquals(0, result.suggestedQuantity());
        assertEquals("OK", result.dataQuality());
        assertEquals(true, result.metadata().get("warmup"));
        assertTrue(result.reason().contains("WARMUP"));
        assertEquals(1, published.size());
        assertEquals(1L, runtimeState.getProcessedCandles());
        assertEquals(1L, runtimeState.getPublishedRecommendations());
        assertEquals(1L, runtimeState.getLastProcessedSequenceNumber());
    }

    @Test
    void shouldMarkDataQualityDegradedWhenSequenceNumberSkips() {
        runtimeState.markRegistered();
        interactor.processCandle(sampleCandle(1L, "281.40", "2026-09-24"), System.nanoTime());
        Recommendation gapped = interactor.processCandle(sampleCandle(3L, "282.00", "2026-09-24"), System.nanoTime());

        assertEquals("DEGRADED", gapped.dataQuality());
    }

    @Test
    void shouldSkipPublishingWhenRegistrationRejected() {
        runtimeState.markRejected();
        Candle candle = sampleCandle(1L, "281.40", "2026-09-24");

        interactor.processCandle(candle, System.nanoTime());

        assertTrue(published.isEmpty());
        assertEquals(1L, runtimeState.getProcessedCandles());
        assertEquals(0L, runtimeState.getPublishedRecommendations());
    }

    @Test
    void shouldIsolateStateBetweenInstrumentsRunsAndTradingDates() {
        runtimeState.markRegistered();

        // Накопим 15 свечей для (run-1, SBER, 2026-04-01)
        for (int i = 1; i <= 15; i++) {
            interactor.processCandle(candle("run-1", "SBER", "2026-04-01", i, 100.0 - i), System.nanoTime());
        }
        // На 16-й свече (run-1, SBER, 2026-04-01) должен открыться BUY
        Recommendation sberBuy = interactor.processCandle(
                candle("run-1", "SBER", "2026-04-01", 16, 86.5),
                System.nanoTime()
        );
        assertEquals(TradingSignal.BUY, sberBuy.signal());

        // Для (run-1, GAZP, 2026-04-01) — другое окно (1/15), прогрев!
        Recommendation gazpRec = interactor.processCandle(
                candle("run-1", "GAZP", "2026-04-01", 1, 150.0),
                System.nanoTime()
        );
        assertEquals(1, gazpRec.metadata().get("candlesInWindow"));
        assertEquals(TradingSignal.HOLD, gazpRec.signal());

        // Для (run-2, SBER, 2026-04-01) — другой прогон (1/15), прогрев!
        Recommendation run2Rec = interactor.processCandle(
                candle("run-2", "SBER", "2026-04-01", 1, 100.0),
                System.nanoTime()
        );
        assertEquals(1, run2Rec.metadata().get("candlesInWindow"));
        assertEquals(TradingSignal.HOLD, run2Rec.signal());

        // Для (run-1, SBER, 2026-04-02) — новая торговая дата начинается с чистого окна и нулевой позиции!
        Recommendation nextDayRec = interactor.processCandle(
                candle("run-1", "SBER", "2026-04-02", 17, 90.0),
                System.nanoTime()
        );
        assertEquals(1, nextDayRec.metadata().get("candlesInWindow"));
        assertEquals(0, nextDayRec.metadata().get("positionBefore"));
        assertEquals(TradingSignal.HOLD, nextDayRec.signal());
    }

    private Candle sampleCandle(long seq, String close, String tradingDate) {
        return candle("run-42", "SBER", tradingDate, seq, Double.parseDouble(close));
    }

    private Candle candle(String runId, String ticker, String tradingDate, long seq, double close) {
        BigDecimal price = BigDecimal.valueOf(close);
        return new Candle(
                "evt-" + runId + "-" + ticker + "-" + seq,
                runId + "-" + ticker + "-00000" + seq,
                runId,
                "market",
                ticker,
                "RUB",
                10,
                "1m",
                seq,
                tradingDate + "T08:15:00Z",
                tradingDate,
                SessionPhase.MAIN_SESSION,
                price,
                price,
                price,
                price,
                150000L,
                false
        );
    }
}
