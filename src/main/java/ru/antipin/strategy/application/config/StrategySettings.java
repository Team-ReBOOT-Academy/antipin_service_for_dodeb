package ru.antipin.strategy.application.config;

/**
 * Конфигурационные параметры стратегии и идентификации сервиса (без привязки к Spring).
 */
public record StrategySettings(
        String secretKey,
        String accountId,
        String accountName,
        String groupId,
        String strategyId,
        String strategyName,
        String serviceName,
        String version
) {
}
