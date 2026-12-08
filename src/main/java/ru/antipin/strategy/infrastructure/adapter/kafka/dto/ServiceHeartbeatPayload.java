package ru.antipin.strategy.infrastructure.adapter.kafka.dto;

import java.util.Map;

public record ServiceHeartbeatPayload(
        String secretKey,
        String accountId,
        String groupId,
        String strategyId,
        String serviceName,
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
