package ru.antipin.strategy.application.usecase;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.antipin.strategy.application.port.in.RestoreStrategyStateUseCase;
import ru.antipin.strategy.application.port.out.StrategyStateRepository;
import ru.antipin.strategy.application.state.ServiceRuntimeState;
import ru.antipin.strategy.domain.strategy.RsiStrategyParameters;

/**
 * Сценарий использования (Use Case): восстановление окон свечей, состояния RSI,
 * позиций и последнего обработанного sequenceNumber из PostgreSQL при старте.
 */
public class RestoreStrategyStateInteractor implements RestoreStrategyStateUseCase {

    private static final Logger log = LoggerFactory.getLogger(RestoreStrategyStateInteractor.class);

    private final StrategyStateRepository stateRepository;
    private final ServiceRuntimeState runtimeState;
    private final RsiStrategyParameters strategyParameters;

    public RestoreStrategyStateInteractor(
            StrategyStateRepository stateRepository,
            ServiceRuntimeState runtimeState,
            RsiStrategyParameters strategyParameters
    ) {
        this.stateRepository = stateRepository;
        this.runtimeState = runtimeState;
        this.strategyParameters = strategyParameters;
    }

    @Override
    public StrategyStateRepository.RecoverySummary restoreOnStartup() {
        StrategyStateRepository.RecoverySummary summary =
                stateRepository.restoreFromStorage(strategyParameters.windowSize());

        runtimeState.restoreCounters(
                summary.totalProcessedCandles(),
                summary.totalPublishedRecommendations(),
                summary.lastProcessedSequenceNumber()
        );

        log.info("Восстановление состояния из БД завершено: состояний стратегии={}, пар (runId+instrument)={}, " +
                        "обработано свечей={}, опубликовано рекомендаций={}, последний seq={}",
                summary.restoredStatesCount(),
                summary.restoredSequencesCount(),
                summary.totalProcessedCandles(),
                summary.totalPublishedRecommendations(),
                summary.lastProcessedSequenceNumber());
        return summary;
    }
}
