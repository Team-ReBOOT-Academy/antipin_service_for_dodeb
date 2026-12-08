package ru.antipin.strategy.domain.model;

import java.util.Map;

/**
 * Доменная модель снимка состояния сервиса для периодического сигнала Heartbeat.
 */
public record ServiceHeartbeat(
        String instanceId,
        String status,
        String startedAt,
        String sentAt,
        long processedCandles,
        long publishedRecommendations,
        Long lastProcessedSequenceNumber,
        Map<String, Object> metadata
) {
}
