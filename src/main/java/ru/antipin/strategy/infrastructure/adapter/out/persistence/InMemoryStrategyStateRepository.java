package ru.antipin.strategy.infrastructure.adapter.out.persistence;

import ru.antipin.strategy.application.port.out.StrategyStateRepository;
import ru.antipin.strategy.domain.model.Candle;
import ru.antipin.strategy.domain.model.Recommendation;
import ru.antipin.strategy.domain.strategy.RsiIndicatorState;
import ru.antipin.strategy.domain.strategy.RunInstrumentKey;
import ru.antipin.strategy.domain.strategy.StrategyStateKey;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Легковесная in-memory реализация порта состояния стратегии (используется в быстрых модульных тестах без СУБД).
 */
public class InMemoryStrategyStateRepository implements StrategyStateRepository {

    private final Map<StrategyStateKey, RsiIndicatorState> states = new ConcurrentHashMap<>();
    private final Map<RunInstrumentKey, Long> lastSequenceByInstrument = new ConcurrentHashMap<>();
    private final Map<String, Recommendation> recommendationsByEventId = new ConcurrentHashMap<>();
    private final Map<String, Recommendation> recommendationsByNaturalKey = new ConcurrentHashMap<>();
    private final Set<String> publishedIds = ConcurrentHashMap.newKeySet();

    @Override
    public synchronized PersistenceResult evaluateAndPersistAtomically(
            Candle candle,
            int maxWindowSize,
            CandleEvaluator evaluator
    ) {
        String naturalKey = candle.runId() + "|" + candle.ticker() + "|" + candle.sequenceNumber();
        Recommendation duplicate = recommendationsByEventId.get(candle.eventId());
        if (duplicate == null) {
            duplicate = recommendationsByNaturalKey.get(naturalKey);
        }
        if (duplicate != null) {
            return new PersistenceResult(duplicate, true);
        }

        StrategyStateKey stateKey = new StrategyStateKey(candle.runId(), candle.ticker(), candle.tradingDate());
        RunInstrumentKey seqKey = new RunInstrumentKey(candle.runId(), candle.ticker());

        RsiIndicatorState workingState = states
                .getOrDefault(stateKey, new RsiIndicatorState(maxWindowSize))
                .copy();
        Long prevSeq = lastSequenceByInstrument.get(seqKey);
        boolean gap = prevSeq != null && candle.sequenceNumber() != prevSeq + 1;

        Recommendation evaluated = evaluator.evaluate(workingState, gap);

        states.put(stateKey, workingState);
        lastSequenceByInstrument.put(
                seqKey,
                prevSeq == null ? candle.sequenceNumber() : Math.max(prevSeq, candle.sequenceNumber())
        );
        recommendationsByEventId.put(candle.eventId(), evaluated);
        recommendationsByNaturalKey.put(naturalKey, evaluated);

        return new PersistenceResult(evaluated, false);
    }

    @Override
    public void markRecommendationPublished(String recommendationId) {
        if (recommendationId != null) {
            publishedIds.add(recommendationId);
        }
    }

    @Override
    public RecoverySummary restoreFromStorage(int maxWindowSize) {
        Long maxSeq = lastSequenceByInstrument.values().stream().max(Long::compareTo).orElse(null);
        return new RecoverySummary(
                states.size(),
                lastSequenceByInstrument.size(),
                recommendationsByEventId.size(),
                publishedIds.size(),
                maxSeq
        );
    }
}
