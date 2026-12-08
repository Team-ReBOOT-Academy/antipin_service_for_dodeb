package ru.antipin.strategy.domain.model;

import java.util.Map;

/**
 * Доменная модель сформированной торговой рекомендации.
 */
public record Recommendation(
        String recommendationId,
        String sourceEventId,
        String correlationId,
        String causationId,
        String runId,
        String instrument,
        long sequenceNumber,
        TradingSignal signal,
        double confidence,
        int suggestedQuantity,
        String dataQuality,
        String reason,
        long processingTimeMs,
        Map<String, Object> metadata
) {
}
