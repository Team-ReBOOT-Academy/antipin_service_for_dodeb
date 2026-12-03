package ru.antipin.strategy.dto;

public record ServiceHeartbeatPayload(
        String secretKey,
        String accountId,
        String groupId,
        String strategyId,
        String serviceName,
        String instanceId,
        String status,
        String version,
        long uptimeSeconds,
        long processedCandles,
        long publishedRecommendations
) {
}
