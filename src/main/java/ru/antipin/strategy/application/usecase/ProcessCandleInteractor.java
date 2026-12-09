package ru.antipin.strategy.application.usecase;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.antipin.strategy.application.port.in.ProcessCandleUseCase;
import ru.antipin.strategy.application.port.out.RecommendationPublisherPort;
import ru.antipin.strategy.application.port.out.StrategyStateRepository;
import ru.antipin.strategy.application.state.ServiceRuntimeState;
import ru.antipin.strategy.domain.model.Candle;
import ru.antipin.strategy.domain.model.Recommendation;
import ru.antipin.strategy.domain.strategy.RsiReversalEngine;
import ru.antipin.strategy.domain.strategy.RsiStrategyParameters;

/**
 * Сценарий использования (Use Case): идемпотентная обработка закрытой свечи,
 * транзакционное сохранение входного события, рекомендации и состояния стратегии ДО публикации в Kafka.
 */
public class ProcessCandleInteractor implements ProcessCandleUseCase {

    private static final Logger log = LoggerFactory.getLogger(ProcessCandleInteractor.class);

    private final ServiceRuntimeState runtimeState;
    private final StrategyStateRepository stateRepository;
    private final RsiReversalEngine strategyEngine;
    private final RsiStrategyParameters strategyParameters;
    private final RecommendationPublisherPort recommendationPublisher;

    public ProcessCandleInteractor(
            ServiceRuntimeState runtimeState,
            StrategyStateRepository stateRepository,
            RsiReversalEngine strategyEngine,
            RsiStrategyParameters strategyParameters,
            RecommendationPublisherPort recommendationPublisher
    ) {
        this.runtimeState = runtimeState;
        this.stateRepository = stateRepository;
        this.strategyEngine = strategyEngine;
        this.strategyParameters = strategyParameters;
        this.recommendationPublisher = recommendationPublisher;
    }

    @Override
    public Recommendation processCandle(Candle candle, long startNanos) {
        if (candle == null) {
            throw new IllegalArgumentException("Доменная модель свечи отсутствует");
        }

        StrategyStateRepository.PersistenceResult result = stateRepository.evaluateAndPersistAtomically(
                candle,
                strategyParameters.windowSize(),
                (workingState, sequenceGap) -> strategyEngine.evaluate(
                        candle,
                        workingState,
                        sequenceGap,
                        strategyParameters,
                        startNanos
                )
        );

        Recommendation recommendation = result.recommendation();
        if (result.duplicate()) {
            log.info("Повторная доставка свечи [{}] (eventId={}, runId={}, seq={}) проигнорирована: " +
                            "повторная рекомендация не создается и не публикуется.",
                    candle.ticker(), candle.eventId(), candle.runId(), candle.sequenceNumber());
            return recommendation;
        }

        runtimeState.recordProcessedCandle(candle.sequenceNumber());

        log.info("Принята свеча [{}] ({} / {}): runId={}, seq={}, Close={}, RSI={}, сигнал={} (conf={}, qty={}), reason={}",
                candle.ticker(),
                candle.tradingDate(),
                candle.sessionPhase(),
                candle.runId(),
                candle.sequenceNumber(),
                candle.close(),
                recommendation.metadata().getOrDefault("rsi", "-"),
                recommendation.signal(),
                recommendation.confidence(),
                recommendation.suggestedQuantity(),
                recommendation.reason()
        );

        if (runtimeState.isRegistrationRejected()) {
            log.warn("Публикация рекомендации пропущена: регистрация сервиса отклонена платформой.");
            return recommendation;
        }
        if (!runtimeState.isRegistered()) {
            log.warn("Статус REGISTERED в текущем запуске еще не подтвержден; отправляем рекомендацию по активной регистрации аккаунта.");
        }

        recommendationPublisher.publish(recommendation, () -> {
            runtimeState.incrementPublishedRecommendations();
            stateRepository.markRecommendationPublished(recommendation.recommendationId());
        });
        return recommendation;
    }
}
