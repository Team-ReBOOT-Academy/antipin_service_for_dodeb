package ru.antipin.strategy.domain.strategy;

import ru.antipin.strategy.domain.model.Candle;
import ru.antipin.strategy.domain.model.Recommendation;
import ru.antipin.strategy.domain.model.SessionPhase;
import ru.antipin.strategy.domain.model.TradingSignal;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/**
 * Детерминированный движок стратегии RSI Reversal.
 * Анализирует только текущую и накопленные предыдущие свечи изолированно по (runId, instrument, tradingDate).
 */
public class RsiReversalEngine {

    public Recommendation evaluate(
            Candle candle,
            RsiIndicatorState state,
            boolean sequenceGap,
            RsiStrategyParameters params,
            long startNanos
    ) {
        synchronized (state) {
            state.appendClose(candle.close(), params);

            String dataQuality = sequenceGap ? "DEGRADED" : "OK";
            int positionBefore = state.getPositionLots();

            Double currentRsi = state.getCurrentRsi();
            Double prevRsi = state.getPrevRsi();

            Map<String, Object> metadata = new LinkedHashMap<>();
            metadata.put("strategy", "rsi-reversal");
            metadata.put("rsiPeriod", params.rsiPeriod());
            metadata.put("candlesInWindow", state.getWindowSize());
            metadata.put("totalCandles", state.getTotalCandlesSeen());
            metadata.put("requiredCandles", params.minCandles());
            metadata.put("tradingDate", candle.tradingDate());
            metadata.put("sessionPhase", candle.sessionPhase().name());
            metadata.put("timeframe", candle.timeframe());
            if (currentRsi != null) {
                metadata.put("rsi", round2(currentRsi));
            }
            if (prevRsi != null) {
                metadata.put("prevRsi", round2(prevRsi));
            }
            metadata.put("positionBefore", positionBefore);

            Decision decision = decide(candle, state, params, positionBefore, currentRsi, prevRsi, metadata);

            metadata.put("positionAfter", state.getPositionLots());
            long processingTimeMs = Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);

            return new Recommendation(
                    UUID.randomUUID().toString(),
                    candle.eventId(),
                    candle.correlationId(),
                    candle.eventId(),
                    candle.runId(),
                    candle.ticker(),
                    candle.sequenceNumber(),
                    decision.signal(),
                    clampConfidence(decision.confidence()),
                    decision.suggestedQuantity(),
                    dataQuality,
                    decision.reason(),
                    processingTimeMs,
                    Map.copyOf(metadata)
            );
        }
    }

    private Decision decide(
            Candle candle,
            RsiIndicatorState state,
            RsiStrategyParameters params,
            int positionBefore,
            Double currentRsi,
            Double prevRsi,
            Map<String, Object> metadata
    ) {
        SessionPhase phase = candle.sessionPhase();

        // 1. Завершение торгового дня (FLATTEN): принудительное закрытие внутридневной позиции и запрет новых входов
        if (phase == SessionPhase.FLATTEN) {
            metadata.put("warmup", false);
            if (positionBefore > 0) {
                state.setPositionLots(0);
                metadata.put("positionEffect", "CLOSE");
                metadata.put("targetPosition", 0);
                return new Decision(
                        TradingSignal.SELL,
                        1.0,
                        positionBefore,
                        "FLATTEN: closing intraday long position (" + positionBefore + " lots) before end of trading day"
                );
            }
            if (positionBefore < 0) {
                int qtyToClose = Math.abs(positionBefore);
                state.setPositionLots(0);
                metadata.put("positionEffect", "CLOSE");
                metadata.put("targetPosition", 0);
                return new Decision(
                        TradingSignal.BUY,
                        1.0,
                        qtyToClose,
                        "FLATTEN: closing intraday short position (" + qtyToClose + " lots) before end of trading day"
                );
            }
            return new Decision(
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    "FLATTEN: no open intraday position, new entries disabled"
            );
        }

        // 2. Период прогрева (недостаточно свечей, флаг warmup или фаза MAIN_SESSION_WARMUP)
        if (state.getTotalCandlesSeen() < params.minCandles()
                || candle.warmup()
                || phase == SessionPhase.MAIN_SESSION_WARMUP
                || currentRsi == null) {
            metadata.put("warmup", true);
            return new Decision(
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    String.format(
                            Locale.US,
                            "WARMUP: accumulated %d/%d candles (phase=%s)",
                            state.getTotalCandlesSeen(),
                            params.minCandles(),
                            phase.name()
                    )
            );
        }

        metadata.put("warmup", false);

        // 3. Вне основной торговой сессии новые позиции не открываются
        if (!phase.allowsNewEntries()) {
            return new Decision(
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    String.format(
                            Locale.US,
                            "%s: holding outside main session (RSI=%.2f)",
                            phase.name(),
                            currentRsi
                    )
            );
        }

        // 4. Нужны как минимум 2 значения RSI для фиксации разворота направления
        if (prevRsi == null) {
            return new Decision(
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    String.format(Locale.US, "RSI=%.2f calculated, awaiting next candle to confirm direction", currentRsi)
            );
        }

        boolean oversoldReversal = (state.isOversoldArmed() || prevRsi <= params.oversoldThreshold())
                && currentRsi > prevRsi
                && currentRsi < params.overboughtThreshold();

        if (oversoldReversal) {
            double extremum = Math.min(state.getMinRsiInZone(), prevRsi);
            state.disarmOversold();

            if (positionBefore < 0) {
                int qtyToClose = Math.abs(positionBefore);
                state.setPositionLots(0);
                metadata.put("positionEffect", "CLOSE");
                metadata.put("targetPosition", 0);
                double conf = computeOversoldConfidence(extremum, params.oversoldThreshold());
                return new Decision(
                        TradingSignal.BUY,
                        conf,
                        qtyToClose,
                        String.format(
                                Locale.US,
                                "RSI reversal up from oversold (%.2f -> %.2f): closing short position",
                                prevRsi, currentRsi
                        )
                );
            }
            if (positionBefore == 0) {
                state.setPositionLots(params.lotsPerTrade());
                double conf = computeOversoldConfidence(extremum, params.oversoldThreshold());
                return new Decision(
                        TradingSignal.BUY,
                        conf,
                        params.lotsPerTrade(),
                        String.format(
                                Locale.US,
                                "RSI reversal up from oversold (%.2f -> %.2f, min=%.2f <= %.1f)",
                                prevRsi, currentRsi, extremum, params.oversoldThreshold()
                        )
                );
            }
            return new Decision(
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    String.format(Locale.US, "RSI recovering (%.2f -> %.2f), long position already open", prevRsi, currentRsi)
            );
        }

        boolean overboughtReversal = (state.isOverboughtArmed() || prevRsi >= params.overboughtThreshold())
                && currentRsi < prevRsi
                && currentRsi > params.oversoldThreshold();

        if (overboughtReversal) {
            double extremum = Math.max(state.getMaxRsiInZone(), prevRsi);
            state.disarmOverbought();

            if (positionBefore > 0) {
                state.setPositionLots(0);
                metadata.put("positionEffect", "CLOSE");
                metadata.put("targetPosition", 0);
                double conf = computeOverboughtConfidence(extremum, params.overboughtThreshold());
                return new Decision(
                        TradingSignal.SELL,
                        conf,
                        positionBefore,
                        String.format(
                                Locale.US,
                                "RSI reversal down from overbought (%.2f -> %.2f, max=%.2f >= %.1f): closing long position",
                                prevRsi, currentRsi, extremum, params.overboughtThreshold()
                        )
                );
            }
            if (positionBefore == 0 && params.allowShort()) {
                state.setPositionLots(-params.lotsPerTrade());
                double conf = computeOverboughtConfidence(extremum, params.overboughtThreshold());
                return new Decision(
                        TradingSignal.SELL,
                        conf,
                        params.lotsPerTrade(),
                        String.format(
                                Locale.US,
                                "RSI reversal down from overbought (%.2f -> %.2f, max=%.2f >= %.1f): opening short",
                                prevRsi, currentRsi, extremum, params.overboughtThreshold()
                        )
                );
            }
            return new Decision(
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    String.format(
                            Locale.US,
                            "RSI overbought reversal (%.2f -> %.2f), short selling disabled or already short",
                            prevRsi, currentRsi
                    )
            );
        }

        if (state.isOversoldArmed()) {
            return new Decision(
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    String.format(Locale.US, "RSI in oversold zone (%.2f), awaiting upward bounce", currentRsi)
            );
        }
        if (state.isOverboughtArmed()) {
            return new Decision(
                    TradingSignal.HOLD,
                    0.0,
                    0,
                    String.format(Locale.US, "RSI in overbought zone (%.2f), awaiting downward turn", currentRsi)
            );
        }

        return new Decision(
                TradingSignal.HOLD,
                0.0,
                0,
                String.format(Locale.US, "RSI neutral (%.2f), holding position", currentRsi)
        );
    }

    private static double computeOversoldConfidence(double extremumRsi, double oversoldThreshold) {
        double depth = Math.max(0.0, oversoldThreshold - extremumRsi);
        return clampConfidence(round2(0.5 + depth / Math.max(1.0, oversoldThreshold)));
    }

    private static double computeOverboughtConfidence(double extremumRsi, double overboughtThreshold) {
        double depth = Math.max(0.0, extremumRsi - overboughtThreshold);
        double span = Math.max(1.0, 100.0 - overboughtThreshold);
        return clampConfidence(round2(0.5 + depth / span));
    }

    private static double clampConfidence(double raw) {
        return Math.max(0.0, Math.min(1.0, raw));
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    private record Decision(TradingSignal signal, double confidence, int suggestedQuantity, String reason) {
    }
}
