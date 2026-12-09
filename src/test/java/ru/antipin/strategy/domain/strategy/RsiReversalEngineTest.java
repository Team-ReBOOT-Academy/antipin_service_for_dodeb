package ru.antipin.strategy.domain.strategy;

import org.junit.jupiter.api.Test;
import ru.antipin.strategy.domain.model.Candle;
import ru.antipin.strategy.domain.model.Recommendation;
import ru.antipin.strategy.domain.model.SessionPhase;
import ru.antipin.strategy.domain.model.TradingSignal;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RsiReversalEngineTest {

    private final RsiReversalEngine engine = new RsiReversalEngine();
    private final RsiStrategyParameters params = RsiStrategyParameters.defaults();

    @Test
    void shouldReturnHoldDuringWarmupAndMainSessionWarmupPhase() {
        RsiIndicatorState state = new RsiIndicatorState(params.windowSize());

        // Свечи 1..14: период прогрева (minCandles = 15)
        for (int i = 1; i <= 14; i++) {
            Candle candle = candle("run-1", "SBER", "2026-04-01", i, 100.0 + i, SessionPhase.MAIN_SESSION, false);
            Recommendation rec = engine.evaluate(candle, state, false, params, System.nanoTime());
            assertEquals(TradingSignal.HOLD, rec.signal());
            assertEquals(0.0, rec.confidence());
            assertEquals(0, rec.suggestedQuantity());
            assertEquals(Boolean.TRUE, rec.metadata().get("warmup"));
            assertTrue(rec.reason().startsWith("WARMUP"));
        }

        // 15-я свеча в фазе MAIN_SESSION_WARMUP — история накоплена, но сделки запрещены
        Candle warmupPhaseCandle = candle("run-1", "SBER", "2026-04-01", 15, 115.0, SessionPhase.MAIN_SESSION_WARMUP, false);
        Recommendation warmupRec = engine.evaluate(warmupPhaseCandle, state, false, params, System.nanoTime());
        assertEquals(TradingSignal.HOLD, warmupRec.signal());
        assertEquals(0.0, warmupRec.confidence());
        assertEquals(0, warmupRec.suggestedQuantity());
        assertEquals(Boolean.TRUE, warmupRec.metadata().get("warmup"));
    }

    @Test
    void shouldGenerateBuyOnOversoldReversalAndSellOnOverboughtReversal() {
        RsiIndicatorState state = new RsiIndicatorState(params.windowSize());

        // 1. Падение 15 свечей (100 -> 86): к 15-й свече RSI = 0.0 (перепроданность)
        long seq = 1;
        for (int i = 0; i < 15; i++) {
            Recommendation rec = engine.evaluate(
                    candle("run-1", "SBER", "2026-04-01", seq++, 100.0 - i, SessionPhase.MAIN_SESSION, false),
                    state, false, params, System.nanoTime()
            );
            assertEquals(TradingSignal.HOLD, rec.signal());
        }

        // 2. Разворот вверх на 16-й свече (86 -> 87): сигнал BUY
        Recommendation buyRec = engine.evaluate(
                candle("run-1", "SBER", "2026-04-01", seq++, 87.0, SessionPhase.MAIN_SESSION, false),
                state, false, params, System.nanoTime()
        );
        assertEquals(TradingSignal.BUY, buyRec.signal());
        assertTrue(buyRec.confidence() > 0.0 && buyRec.confidence() <= 1.0);
        assertEquals(params.lotsPerTrade(), buyRec.suggestedQuantity());
        assertEquals(1, state.getPositionLots());
        assertNotNull(buyRec.metadata().get("rsi"));
        assertEquals(Boolean.FALSE, buyRec.metadata().get("warmup"));

        // 3. Рост до зоны перекупленности (RSI >= 70)
        for (int i = 1; i <= 20; i++) {
            Recommendation holdOrRise = engine.evaluate(
                    candle("run-1", "SBER", "2026-04-01", seq++, 87.0 + i * 2.0, SessionPhase.MAIN_SESSION, false),
                    state, false, params, System.nanoTime()
            );
            assertEquals(TradingSignal.HOLD, holdOrRise.signal());
        }
        assertTrue((Double) state.getCurrentRsi() >= params.overboughtThreshold());

        // 4. Разворот вниз из перекупленности: закрытие длинной позиции (SELL + positionEffect=CLOSE)
        Recommendation sellRec = engine.evaluate(
                candle("run-1", "SBER", "2026-04-01", seq, 125.0, SessionPhase.MAIN_SESSION, false),
                state, false, params, System.nanoTime()
        );
        assertEquals(TradingSignal.SELL, sellRec.signal());
        assertTrue(sellRec.confidence() > 0.0 && sellRec.confidence() <= 1.0);
        assertEquals(params.lotsPerTrade(), sellRec.suggestedQuantity());
        assertEquals("CLOSE", sellRec.metadata().get("positionEffect"));
        assertEquals(0, sellRec.metadata().get("targetPosition"));
        assertEquals(0, state.getPositionLots());
    }

    @Test
    void shouldNotOpenPositionsOutsideMainSessionAndShouldFlattenIntradayPosition() {
        RsiIndicatorState state = new RsiIndicatorState(params.windowSize());

        // Падение 15 свечей в OUTSIDE_MAIN_SESSION
        long seq = 1;
        for (int i = 0; i < 15; i++) {
            engine.evaluate(
                    candle("run-1", "SBER", "2026-04-01", seq++, 100.0 - i, SessionPhase.OUTSIDE_MAIN_SESSION, false),
                    state, false, params, System.nanoTime()
            );
        }

        // Разворот вверх в OUTSIDE_MAIN_SESSION — вход запрещен
        Recommendation outsideRec = engine.evaluate(
                candle("run-1", "SBER", "2026-04-01", seq++, 88.0, SessionPhase.OUTSIDE_MAIN_SESSION, false),
                state, false, params, System.nanoTime()
        );
        assertEquals(TradingSignal.HOLD, outsideRec.signal());
        assertEquals(0, outsideRec.suggestedQuantity());
        assertEquals(0, state.getPositionLots());

        // В основной сессии (MAIN_SESSION) переходим к отскоку после еще одного мини-спада -> открываем BUY
        for (int i = 0; i < 14; i++) {
            engine.evaluate(
                    candle("run-1", "SBER", "2026-04-01", seq++, 88.0 - i, SessionPhase.MAIN_SESSION, false),
                    state, false, params, System.nanoTime()
            );
        }
        Recommendation buyInMain = engine.evaluate(
                candle("run-1", "SBER", "2026-04-01", seq++, 76.0, SessionPhase.MAIN_SESSION, false),
                state, false, params, System.nanoTime()
        );
        assertEquals(TradingSignal.BUY, buyInMain.signal());
        assertEquals(1, state.getPositionLots());

        // В фазе FLATTEN позиция обязательно закрывается с CLOSE и targetPosition=0
        Recommendation flattenRec = engine.evaluate(
                candle("run-1", "SBER", "2026-04-01", seq++, 76.5, SessionPhase.FLATTEN, false),
                state, false, params, System.nanoTime()
        );
        assertEquals(TradingSignal.SELL, flattenRec.signal());
        assertEquals(1.0, flattenRec.confidence());
        assertEquals(1, flattenRec.suggestedQuantity());
        assertEquals("CLOSE", flattenRec.metadata().get("positionEffect"));
        assertEquals(0, flattenRec.metadata().get("targetPosition"));
        assertEquals(0, state.getPositionLots());

        // Повторная свеча в FLATTEN при нулевой позиции — HOLD (новые входы запрещены)
        Recommendation afterFlatten = engine.evaluate(
                candle("run-1", "SBER", "2026-04-01", seq, 75.0, SessionPhase.FLATTEN, false),
                state, false, params, System.nanoTime()
        );
        assertEquals(TradingSignal.HOLD, afterFlatten.signal());
        assertEquals(0, afterFlatten.suggestedQuantity());
    }

    @Test
    void shouldAcceptWeekendCandlesAndIsolateStateByTradingDate() {
        // 2026-04-04 — суббота! Стратегия не должна отбрасывать свечи по дню недели.
        RsiIndicatorState saturdayState = new RsiIndicatorState(params.windowSize());
        for (int i = 1; i <= 15; i++) {
            Candle saturdayCandle = new Candle(
                    "evt-sat-" + i, "corr-" + i, "run-weekend", "market",
                    "SBER", "RUB", 10, "1m", i,
                    "2026-04-04T10:00:00Z", "2026-04-04", SessionPhase.MAIN_SESSION,
                    BigDecimal.valueOf(100 - i + 1), BigDecimal.valueOf(101 - i + 1),
                    BigDecimal.valueOf(99 - i + 1), BigDecimal.valueOf(100 - i),
                    500L, false
            );
            Recommendation rec = engine.evaluate(saturdayCandle, saturdayState, false, params, System.nanoTime());
            assertEquals("2026-04-04", rec.metadata().get("tradingDate"));
        }
        assertEquals(15, saturdayState.getTotalCandlesSeen());
        assertNotNull(saturdayState.getCurrentRsi());
    }

    @Test
    void shouldProduceDeterministicReproducibleResultsAndKeepBoundedWindow() {
        List<Double> prices = List.of(
                100.0, 99.0, 98.0, 97.0, 96.0, 95.0, 94.0, 93.0, 92.0, 91.0,
                90.0, 89.0, 88.0, 87.0, 86.0, 87.5, 90.0, 95.0, 100.0, 105.0,
                110.0, 115.0, 120.0, 125.0, 130.0, 135.0, 140.0, 145.0, 150.0, 148.0,
                147.0, 146.0, 145.0, 144.0, 143.0, 142.0, 141.0, 140.0, 139.0, 138.0,
                137.0, 136.0, 135.0, 134.0, 133.0, 132.0, 131.0, 130.0, 129.0, 128.0,
                127.0, 126.0, 125.0, 124.0, 123.0
        );

        RsiIndicatorState stateA = new RsiIndicatorState(params.windowSize());
        RsiIndicatorState stateB = new RsiIndicatorState(params.windowSize());

        List<TradingSignal> signalsA = new ArrayList<>();
        List<TradingSignal> signalsB = new ArrayList<>();
        List<Double> confidencesA = new ArrayList<>();
        List<Double> confidencesB = new ArrayList<>();

        for (int i = 0; i < prices.size(); i++) {
            Recommendation recA = engine.evaluate(
                    candle("run-A", "GAZP", "2026-04-01", i + 1L, prices.get(i), SessionPhase.MAIN_SESSION, false),
                    stateA, false, params, System.nanoTime()
            );
            Recommendation recB = engine.evaluate(
                    candle("run-B", "GAZP", "2026-04-01", i + 1L, prices.get(i), SessionPhase.MAIN_SESSION, false),
                    stateB, false, params, System.nanoTime()
            );
            signalsA.add(recA.signal());
            signalsB.add(recB.signal());
            confidencesA.add(recA.confidence());
            confidencesB.add(recB.confidence());
        }

        assertEquals(signalsA, signalsB);
        assertEquals(confidencesA, confidencesB);
        assertEquals(params.windowSize(), stateA.getWindowSize());
        assertTrue(stateA.getTotalCandlesSeen() > params.windowSize());
    }

    private Candle candle(
            String runId,
            String ticker,
            String tradingDate,
            long seq,
            double close,
            SessionPhase phase,
            boolean warmup
    ) {
        BigDecimal price = BigDecimal.valueOf(close);
        return new Candle(
                "evt-" + runId + "-" + ticker + "-" + seq,
                "corr-" + runId + "-" + ticker + "-" + seq,
                runId,
                "market",
                ticker,
                "RUB",
                10,
                "1m",
                seq,
                tradingDate + "T10:00:00Z",
                tradingDate,
                phase,
                price,
                price,
                price,
                price,
                1000L,
                warmup
        );
    }
}
