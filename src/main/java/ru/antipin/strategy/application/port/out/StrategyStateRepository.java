package ru.antipin.strategy.application.port.out;

import ru.antipin.strategy.domain.model.Candle;
import ru.antipin.strategy.domain.model.Recommendation;
import ru.antipin.strategy.domain.strategy.RsiIndicatorState;
import ru.antipin.strategy.domain.strategy.RunInstrumentKey;
import ru.antipin.strategy.domain.strategy.StrategyStateKey;

/**
 * Выходной порт транзакционного хранения свечей, рекомендаций, состояний стратегии
 * и восстановления состояния при запуске сервиса.
 */
public interface StrategyStateRepository {

    @FunctionalInterface
    interface CandleEvaluator {
        Recommendation evaluate(RsiIndicatorState workingState, boolean sequenceGap);
    }

    record PersistenceResult(Recommendation recommendation, boolean duplicate) {
    }

    record RecoverySummary(
            int restoredStatesCount,
            int restoredSequencesCount,
            long totalProcessedCandles,
            long totalPublishedRecommendations,
            Long lastProcessedSequenceNumber
    ) {
    }

    /**
     * Идемпотентно и атомарно обрабатывает входную свечу:
     * - если свеча (по eventId или runId+instrument+sequenceNumber) уже обработана,
     *   не меняет состояние стратегии, не создает новую запись и возвращает ранее сохраненную рекомендацию (duplicate = true);
     * - иначе в одной транзакции сохраняет входную свечу, рассчитывает рекомендацию (с уникальным sourceEventId),
     *   обновляет состояние стратегии и последний sequenceNumber (duplicate = false).
     */
    PersistenceResult evaluateAndPersistAtomically(
            Candle candle,
            int maxWindowSize,
            CandleEvaluator evaluator
    );

    void markRecommendationPublished(String recommendationId);

    RecoverySummary restoreFromStorage(int maxWindowSize);

    RsiIndicatorState getOrCreateState(StrategyStateKey key, int maxWindowSize);

    boolean checkAndUpdateSequenceGap(RunInstrumentKey key, long sequenceNumber);
}
