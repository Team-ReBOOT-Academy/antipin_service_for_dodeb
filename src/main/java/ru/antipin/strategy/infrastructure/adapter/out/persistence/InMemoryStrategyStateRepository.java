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
import java.util.concurrent.atomic.AtomicBoolean;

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
        Recommendation existingByEvent = recommendationsByEventId.get(candle.eventId());
        if (existingByEvent != null) {
            return new PersistenceResult(existingByEvent, true);
        }
        Recommendation existingByNatural = recommendationsByNaturalKey.get(naturalKey);
        if (existingByNatural != null) {
            return new PersistenceResult(existingByNatural, true);
        }

        StrategyStateKey stateKey = new StrategyStateKey(candle.runId(), candle.ticker(), candle.tradingDate());
        RunInstrumentKey seqKey = new RunInstrumentKey(candle.runId(), candle.ticker());

        RsiIndicatorState workingState = getOrCreateState(stateKey, maxWindowSize).copy();
        Long prevSeq = lastSequenceByInstrument.get(seqKey);
        boolean gap = prevSeq != null && candle.sequenceNumber() != prevSeq + 1;

        Recommendation evaluated = evaluator.evaluate(workingState, gap);

        states.put(stateKey, workingState);
        lastSequenceByInstrument.put(seqKey, prevSeq == null ? candle.sequenceNumber() : Math.max(prevSeq, candle.sequenceNumber()));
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

    @Override
    public RsiIndicatorState getOrCreateState(StrategyStateKey key, int maxWindowSize) {
        return states.computeIfAbsent(key, ignored -> new RsiIndicatorState(maxWindowSize));
    }

    @Override
    public boolean checkAndUpdateSequenceGap(RunInstrumentKey key, long sequenceNumber) {
        AtomicBoolean gapDetected = new AtomicBoolean(false);
        lastSequenceByInstrument.compute(key, (ignored, prevSeq) -> {
            if (prevSeq == null) {
                return sequenceNumber;
            }
            if (sequenceNumber != prevSeq + 1) {
                gapDetected.set(true);
            }
            return Math.max(prevSeq, sequenceNumber);
        });
        return gapDetected.get();
    }
}
