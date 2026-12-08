package ru.antipin.strategy.application.usecase;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.antipin.strategy.application.port.in.ProcessCandleUseCase;
import ru.antipin.strategy.application.port.out.RecommendationPublisherPort;
import ru.antipin.strategy.application.state.ServiceRuntimeState;
import ru.antipin.strategy.domain.model.Candle;
import ru.antipin.strategy.domain.model.Recommendation;
import ru.antipin.strategy.domain.model.TradingSignal;

import java.util.Map;
import java.util.UUID;

/**
 * Сценарий использования (Use Case): обработка закрытой свечи, генерация рекомендации HOLD
 * и публикация через выходной порт.
 */
public class ProcessCandleInteractor implements ProcessCandleUseCase {

    private static final Logger log = LoggerFactory.getLogger(ProcessCandleInteractor.class);

    private final ServiceRuntimeState runtimeState;
    private final RecommendationPublisherPort recommendationPublisher;

    public ProcessCandleInteractor(
            ServiceRuntimeState runtimeState,
            RecommendationPublisherPort recommendationPublisher
    ) {
        this.runtimeState = runtimeState;
        this.recommendationPublisher = recommendationPublisher;
    }

    @Override
    public Recommendation processCandle(Candle candle, long startNanos) {
        if (candle == null) {
            throw new IllegalArgumentException("Доменная модель свечи отсутствует");
        }

        runtimeState.recordProcessedCandle(candle.sequenceNumber());

        long processingTimeMs = Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
        Recommendation recommendation = new Recommendation(
                UUID.randomUUID().toString(),
                candle.eventId(),
                candle.correlationId(),
                candle.eventId(),
                candle.runId(),
                candle.ticker(),
                candle.sequenceNumber(),
                TradingSignal.HOLD,
                0.0,
                0,
                "OK",
                "Baseline HOLD recommendation (Practice 3)",
                processingTimeMs,
                Map.of("mode", "baseline-hold", "timeframe", candle.timeframe())
        );

        log.info("Принята свеча [{}]: runId={}, seq={}, время={}, Open={}, Close={}, High={}, Low={}, Vol={}",
                candle.ticker(),
                candle.runId(),
                candle.sequenceNumber(),
                candle.candleTime(),
                candle.open(),
                candle.close(),
                candle.high(),
                candle.low(),
                candle.volume()
        );

        if (runtimeState.isRegistrationRejected()) {
            log.warn("Публикация рекомендации пропущена: регистрация сервиса отклонена платформой.");
            return recommendation;
        }
        if (!runtimeState.isRegistered()) {
            log.warn("Статус REGISTERED в текущем запуске еще не подтвержден; отправляем рекомендацию по активной регистрации аккаунта.");
        }

        recommendationPublisher.publish(recommendation, runtimeState::incrementPublishedRecommendations);
        return recommendation;
    }
}
