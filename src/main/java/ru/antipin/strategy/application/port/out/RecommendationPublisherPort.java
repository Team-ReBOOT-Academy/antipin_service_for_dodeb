package ru.antipin.strategy.application.port.out;

import ru.antipin.strategy.domain.model.Recommendation;

/**
 * Выходной порт публикации торговой рекомендации во внешнюю шину сообщений.
 */
public interface RecommendationPublisherPort {
    void publish(Recommendation recommendation, Runnable onSuccess);
}
