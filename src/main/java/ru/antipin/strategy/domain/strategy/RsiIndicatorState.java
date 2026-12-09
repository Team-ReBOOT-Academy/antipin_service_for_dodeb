package ru.antipin.strategy.domain.strategy;

import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

/**
 * Мутируемое состояние скользящего окна свечей, индикатора RSI и внутридневной позиции
 * для конкретной тройки (runId, instrument, tradingDate).
 */
public class RsiIndicatorState {

    public record Snapshot(
            List<BigDecimal> closeWindow,
            int totalCandlesSeen,
            BigDecimal prevClose,
            double sumInitialGain,
            double sumInitialLoss,
            double avgGain,
            double avgLoss,
            Double prevRsi,
            Double currentRsi,
            boolean oversoldArmed,
            double minRsiInZone,
            boolean overboughtArmed,
            double maxRsiInZone,
            int positionLots
    ) {
    }

    private final Deque<BigDecimal> closeWindow = new ArrayDeque<>();
    private final int maxWindowSize;

    private int totalCandlesSeen = 0;
    private BigDecimal prevClose = null;
    private double sumInitialGain = 0.0;
    private double sumInitialLoss = 0.0;
    private double avgGain = 0.0;
    private double avgLoss = 0.0;
    private Double prevRsi = null;
    private Double currentRsi = null;

    private boolean oversoldArmed = false;
    private double minRsiInZone = 100.0;
    private boolean overboughtArmed = false;
    private double maxRsiInZone = 0.0;

    private int positionLots = 0;

    public RsiIndicatorState(int maxWindowSize) {
        this.maxWindowSize = maxWindowSize;
    }

    public static RsiIndicatorState fromSnapshot(Snapshot snapshot, int maxWindowSize) {
        RsiIndicatorState state = new RsiIndicatorState(maxWindowSize);
        if (snapshot.closeWindow() != null) {
            for (BigDecimal price : snapshot.closeWindow()) {
                state.closeWindow.addLast(price);
                while (state.closeWindow.size() > maxWindowSize) {
                    state.closeWindow.pollFirst();
                }
            }
        }
        state.totalCandlesSeen = snapshot.totalCandlesSeen();
        state.prevClose = snapshot.prevClose();
        state.sumInitialGain = snapshot.sumInitialGain();
        state.sumInitialLoss = snapshot.sumInitialLoss();
        state.avgGain = snapshot.avgGain();
        state.avgLoss = snapshot.avgLoss();
        state.prevRsi = snapshot.prevRsi();
        state.currentRsi = snapshot.currentRsi();
        state.oversoldArmed = snapshot.oversoldArmed();
        state.minRsiInZone = snapshot.minRsiInZone();
        state.overboughtArmed = snapshot.overboughtArmed();
        state.maxRsiInZone = snapshot.maxRsiInZone();
        state.positionLots = snapshot.positionLots();
        return state;
    }

    public synchronized Snapshot toSnapshot() {
        return new Snapshot(
                List.copyOf(closeWindow),
                totalCandlesSeen,
                prevClose,
                sumInitialGain,
                sumInitialLoss,
                avgGain,
                avgLoss,
                prevRsi,
                currentRsi,
                oversoldArmed,
                minRsiInZone,
                overboughtArmed,
                maxRsiInZone,
                positionLots
        );
    }

    public synchronized RsiIndicatorState copy() {
        return fromSnapshot(toSnapshot(), maxWindowSize);
    }

    /**
     * Обновляет скользящее окно цен и инкрементально рассчитывает RSI по методу Уилдера
     * исключительно по текущей и предыдущим свечам.
     */
    public void appendClose(BigDecimal close, RsiStrategyParameters params) {
        closeWindow.addLast(close);
        while (closeWindow.size() > maxWindowSize) {
            closeWindow.pollFirst();
        }
        totalCandlesSeen++;

        if (totalCandlesSeen == 1) {
            prevClose = close;
            prevRsi = null;
            currentRsi = null;
            return;
        }

        double diff = close.subtract(prevClose).doubleValue();
        double gain = Math.max(0.0, diff);
        double loss = Math.max(0.0, -diff);
        prevClose = close;

        int diffsCount = totalCandlesSeen - 1;
        int period = params.rsiPeriod();

        if (diffsCount < period) {
            sumInitialGain += gain;
            sumInitialLoss += loss;
            return;
        }

        if (diffsCount == period) {
            sumInitialGain += gain;
            sumInitialLoss += loss;
            avgGain = sumInitialGain / period;
            avgLoss = sumInitialLoss / period;
            prevRsi = null;
            currentRsi = calculateRsi(avgGain, avgLoss);
        } else {
            avgGain = (avgGain * (period - 1) + gain) / period;
            avgLoss = (avgLoss * (period - 1) + loss) / period;
            prevRsi = currentRsi;
            currentRsi = calculateRsi(avgGain, avgLoss);
        }

        updateZoneTracking(currentRsi, params);
    }

    private void updateZoneTracking(double rsi, RsiStrategyParameters params) {
        if (rsi <= params.oversoldThreshold()) {
            oversoldArmed = true;
            minRsiInZone = Math.min(minRsiInZone, rsi);
        } else if (rsi >= 50.0) {
            oversoldArmed = false;
            minRsiInZone = 100.0;
        }

        if (rsi >= params.overboughtThreshold()) {
            overboughtArmed = true;
            maxRsiInZone = Math.max(maxRsiInZone, rsi);
        } else if (rsi <= 50.0) {
            overboughtArmed = false;
            maxRsiInZone = 0.0;
        }
    }

    private static double calculateRsi(double avgGain, double avgLoss) {
        if (avgLoss == 0.0) {
            return avgGain == 0.0 ? 50.0 : 100.0;
        }
        double rs = avgGain / avgLoss;
        return 100.0 - (100.0 / (1.0 + rs));
    }

    public List<BigDecimal> getCloseWindowSnapshot() {
        return List.copyOf(closeWindow);
    }

    public int getWindowSize() {
        return closeWindow.size();
    }

    public int getTotalCandlesSeen() {
        return totalCandlesSeen;
    }

    public Double getPrevRsi() {
        return prevRsi;
    }

    public Double getCurrentRsi() {
        return currentRsi;
    }

    public boolean isOversoldArmed() {
        return oversoldArmed;
    }

    public double getMinRsiInZone() {
        return minRsiInZone;
    }

    public boolean isOverboughtArmed() {
        return overboughtArmed;
    }

    public double getMaxRsiInZone() {
        return maxRsiInZone;
    }

    public void disarmOversold() {
        this.oversoldArmed = false;
        this.minRsiInZone = 100.0;
    }

    public void disarmOverbought() {
        this.overboughtArmed = false;
        this.maxRsiInZone = 0.0;
    }

    public int getPositionLots() {
        return positionLots;
    }

    public void setPositionLots(int positionLots) {
        this.positionLots = positionLots;
    }
}
