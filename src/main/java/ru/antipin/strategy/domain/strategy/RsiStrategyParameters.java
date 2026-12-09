package ru.antipin.strategy.domain.strategy;

/**
 * Конфигурационные параметры торговой стратегии RSI Reversal.
 */
public record RsiStrategyParameters(
        int rsiPeriod,
        int minCandles,
        int windowSize,
        double oversoldThreshold,
        double overboughtThreshold,
        int lotsPerTrade,
        boolean allowShort
) {
    public RsiStrategyParameters {
        if (rsiPeriod < 2) {
            throw new IllegalArgumentException("rsiPeriod должен быть >= 2");
        }
        if (minCandles < rsiPeriod + 1) {
            throw new IllegalArgumentException("minCandles должен быть >= rsiPeriod + 1");
        }
        if (windowSize < minCandles) {
            throw new IllegalArgumentException("windowSize должен быть >= minCandles");
        }
        if (oversoldThreshold <= 0.0 || oversoldThreshold >= 50.0) {
            throw new IllegalArgumentException("oversoldThreshold должен быть в диапазоне (0, 50)");
        }
        if (overboughtThreshold <= oversoldThreshold || overboughtThreshold >= 100.0) {
            throw new IllegalArgumentException("overboughtThreshold должен быть в диапазоне (oversoldThreshold, 100)");
        }
        if (lotsPerTrade <= 0) {
            throw new IllegalArgumentException("lotsPerTrade должен быть > 0");
        }
    }

    public static RsiStrategyParameters defaults() {
        return new RsiStrategyParameters(14, 15, 50, 30.0, 70.0, 1, false);
    }
}
