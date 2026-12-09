package ru.antipin.strategy.infrastructure.adapter.out.persistence;

import org.springframework.stereotype.Repository;
import ru.antipin.strategy.application.port.out.StrategyStateRepository;
import ru.antipin.strategy.domain.strategy.RsiIndicatorState;
import ru.antipin.strategy.domain.strategy.RunInstrumentKey;
import ru.antipin.strategy.domain.strategy.StrategyStateKey;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * In-memory реализация хранилища состояния стратегии и контроля последовательности sequenceNumber.
 * В будущем может быть заменена на PostgreSQL-адаптер без изменения доменной логики и Use Cases.
 */
@Repository
public class InMemoryStrategyStateRepository implements StrategyStateRepository {

    private final Map<StrategyStateKey, RsiIndicatorState> states = new ConcurrentHashMap<>();
    private final Map<RunInstrumentKey, Long> lastSequenceByInstrument = new ConcurrentHashMap<>();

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
