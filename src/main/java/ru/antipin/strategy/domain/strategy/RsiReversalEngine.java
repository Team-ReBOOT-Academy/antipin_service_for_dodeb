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
 *
 * <p>Порядок правил (первое сработавшее побеждает):
 * <ol>
 *   <li>FLATTEN — принудительное закрытие внутридневной позиции;</li>
 *   <li>прогрев — недостаточно свечей, флаг warmup или MAIN_SESSION_WARMUP;</li>
 *   <li>вне основной сессии новые позиции не открываются;</li>
 *   <li>разворот из зоны перепроданности / перекупленности;</li>
 *   <li>иначе HOLD.</li>
 * </ol>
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

            Context ctx = new Context(candle, state, params, state.getPositionLots(),
                    state.getCurrentRsi(), state.getPrevRsi(), buildBaseMetadata(candle, state, params));

            Decision decision = decide(ctx);

            ctx.metadata().put("positionAfter", state.getPositionLots());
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
                    sequenceGap ? "DEGRADED" : "OK",
                    decision.reason(),
                    processingTimeMs,
                    Map.copyOf(ctx.metadata())
            );
        }
    }

    // ---------------------------------------------------------------- принятие решения

    private Decision decide(Context ctx) {
        if (ctx.phase() == SessionPhase.FLATTEN) {
            ctx.metadata().put("warmup", false);
            return decideFlatten(ctx);
        }
        if (isWarmup(ctx)) {
            ctx.metadata().put("warmup", true);
            return holdWarmup(ctx);
        }
        ctx.metadata().put("warmup", false);

        if (!ctx.phase().allowsNewEntries()) {
            return hold(String.format(Locale.US, "%s: holding outside main session (RSI=%.2f)",
                    ctx.phase().name(), ctx.currentRsi()));
        }
        if (ctx.prevRsi() == null) {
            return hold(String.format(Locale.US,
                    "RSI=%.2f calculated, awaiting next candle to confirm direction", ctx.currentRsi()));
        }
        if (isOversoldReversal(ctx)) {
            return decideOversoldReversal(ctx);
        }
        if (isOverboughtReversal(ctx)) {
            return decideOverboughtReversal(ctx);
        }
        return holdInsideZone(ctx);
    }

    private boolean isWarmup(Context ctx) {
        return ctx.state().getTotalCandlesSeen() < ctx.params().minCandles()
                || ctx.candle().warmup()
                || ctx.phase() == SessionPhase.MAIN_SESSION_WARMUP
                || ctx.currentRsi() == null;
    }

    private boolean isOversoldReversal(Context ctx) {
        return (ctx.state().isOversoldArmed() || ctx.prevRsi() <= ctx.params().oversoldThreshold())
                && ctx.currentRsi() > ctx.prevRsi()
                && ctx.currentRsi() < ctx.params().overboughtThreshold();
    }

    private boolean isOverboughtReversal(Context ctx) {
        return (ctx.state().isOverboughtArmed() || ctx.prevRsi() >= ctx.params().overboughtThreshold())
                && ctx.currentRsi() < ctx.prevRsi()
                && ctx.currentRsi() > ctx.params().oversoldThreshold();
    }

    // ---------------------------------------------------------------- отдельные правила

    /** Конец торгового дня: позиция закрывается принудительно, новые входы запрещены. */
    private Decision decideFlatten(Context ctx) {
        int position = ctx.positionBefore();
        if (position == 0) {
            return hold("FLATTEN: no open intraday position, new entries disabled");
        }
        TradingSignal closingSignal = position > 0 ? TradingSignal.SELL : TradingSignal.BUY;
        String side = position > 0 ? "long" : "short";
        int quantity = Math.abs(position);
        markClosed(ctx);
        return new Decision(closingSignal, 1.0, quantity, String.format(Locale.US,
                "FLATTEN: closing intraday %s position (%d lots) before end of trading day", side, quantity));
    }

    /** Разворот вверх из перепроданности: закрываем шорт либо открываем лонг. */
    private Decision decideOversoldReversal(Context ctx) {
        RsiIndicatorState state = ctx.state();
        RsiStrategyParameters params = ctx.params();
        double extremum = Math.min(state.getMinRsiInZone(), ctx.prevRsi());
        state.disarmOversold();
        double confidence = confidenceBelow(extremum, params.oversoldThreshold());

        if (ctx.positionBefore() < 0) {
            int quantity = Math.abs(ctx.positionBefore());
            markClosed(ctx);
            return new Decision(TradingSignal.BUY, confidence, quantity, String.format(Locale.US,
                    "RSI reversal up from oversold (%.2f -> %.2f): closing short position",
                    ctx.prevRsi(), ctx.currentRsi()));
        }
        if (ctx.positionBefore() == 0) {
            state.setPositionLots(params.lotsPerTrade());
            return new Decision(TradingSignal.BUY, confidence, params.lotsPerTrade(), String.format(Locale.US,
                    "RSI reversal up from oversold (%.2f -> %.2f, min=%.2f <= %.1f)",
                    ctx.prevRsi(), ctx.currentRsi(), extremum, params.oversoldThreshold()));
        }
        return hold(String.format(Locale.US,
                "RSI recovering (%.2f -> %.2f), long position already open", ctx.prevRsi(), ctx.currentRsi()));
    }

    /** Разворот вниз из перекупленности: закрываем лонг либо (если разрешено) открываем шорт. */
    private Decision decideOverboughtReversal(Context ctx) {
        RsiIndicatorState state = ctx.state();
        RsiStrategyParameters params = ctx.params();
        double extremum = Math.max(state.getMaxRsiInZone(), ctx.prevRsi());
        state.disarmOverbought();
        double confidence = confidenceAbove(extremum, params.overboughtThreshold());

        if (ctx.positionBefore() > 0) {
            int quantity = ctx.positionBefore();
            markClosed(ctx);
            return new Decision(TradingSignal.SELL, confidence, quantity, String.format(Locale.US,
                    "RSI reversal down from overbought (%.2f -> %.2f, max=%.2f >= %.1f): closing long position",
                    ctx.prevRsi(), ctx.currentRsi(), extremum, params.overboughtThreshold()));
        }
        if (ctx.positionBefore() == 0 && params.allowShort()) {
            state.setPositionLots(-params.lotsPerTrade());
            return new Decision(TradingSignal.SELL, confidence, params.lotsPerTrade(), String.format(Locale.US,
                    "RSI reversal down from overbought (%.2f -> %.2f, max=%.2f >= %.1f): opening short",
                    ctx.prevRsi(), ctx.currentRsi(), extremum, params.overboughtThreshold()));
        }
        return hold(String.format(Locale.US,
                "RSI overbought reversal (%.2f -> %.2f), short selling disabled or already short",
                ctx.prevRsi(), ctx.currentRsi()));
    }

    private Decision holdWarmup(Context ctx) {
        return hold(String.format(Locale.US, "WARMUP: accumulated %d/%d candles (phase=%s)",
                ctx.state().getTotalCandlesSeen(), ctx.params().minCandles(), ctx.phase().name()));
    }

    private Decision holdInsideZone(Context ctx) {
        if (ctx.state().isOversoldArmed()) {
            return hold(String.format(Locale.US,
                    "RSI in oversold zone (%.2f), awaiting upward bounce", ctx.currentRsi()));
        }
        if (ctx.state().isOverboughtArmed()) {
            return hold(String.format(Locale.US,
                    "RSI in overbought zone (%.2f), awaiting downward turn", ctx.currentRsi()));
        }
        return hold(String.format(Locale.US, "RSI neutral (%.2f), holding position", ctx.currentRsi()));
    }

    // ---------------------------------------------------------------- вспомогательные методы

    private Map<String, Object> buildBaseMetadata(Candle candle, RsiIndicatorState state, RsiStrategyParameters params) {
        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put("strategy", "rsi-reversal");
        metadata.put("rsiPeriod", params.rsiPeriod());
        metadata.put("candlesInWindow", state.getWindowSize());
        metadata.put("totalCandles", state.getTotalCandlesSeen());
        metadata.put("requiredCandles", params.minCandles());
        metadata.put("tradingDate", candle.tradingDate());
        metadata.put("sessionPhase", candle.sessionPhase().name());
        metadata.put("timeframe", candle.timeframe());
        if (state.getCurrentRsi() != null) {
            metadata.put("rsi", round2(state.getCurrentRsi()));
        }
        if (state.getPrevRsi() != null) {
            metadata.put("prevRsi", round2(state.getPrevRsi()));
        }
        metadata.put("positionBefore", state.getPositionLots());
        return metadata;
    }

    /** Явное закрытие позиции по Главе 8: positionEffect = CLOSE и targetPosition = 0. */
    private void markClosed(Context ctx) {
        ctx.state().setPositionLots(0);
        ctx.metadata().put("positionEffect", "CLOSE");
        ctx.metadata().put("targetPosition", 0);
    }

    private static Decision hold(String reason) {
        return new Decision(TradingSignal.HOLD, 0.0, 0, reason);
    }

    /** Чем глубже RSI уходил ниже порога перепроданности, тем выше уверенность. */
    private static double confidenceBelow(double extremumRsi, double oversoldThreshold) {
        double depth = Math.max(0.0, oversoldThreshold - extremumRsi);
        return clampConfidence(round2(0.5 + depth / Math.max(1.0, oversoldThreshold)));
    }

    /** Чем глубже RSI уходил выше порога перекупленности, тем выше уверенность. */
    private static double confidenceAbove(double extremumRsi, double overboughtThreshold) {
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

    /** Все входные данные одного расчета; metadata изменяемая и пополняется по ходу принятия решения. */
    private record Context(
            Candle candle,
            RsiIndicatorState state,
            RsiStrategyParameters params,
            int positionBefore,
            Double currentRsi,
            Double prevRsi,
            Map<String, Object> metadata
    ) {
        SessionPhase phase() {
            return candle.sessionPhase();
        }
    }

    private record Decision(TradingSignal signal, double confidence, int suggestedQuantity, String reason) {
    }
}
