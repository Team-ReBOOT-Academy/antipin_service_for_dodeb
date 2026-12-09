package ru.antipin.strategy.infrastructure.adapter.kafka.dto;

public record MarketCandleClosedPayload(
        String runId,
        String groupId,
        InstrumentPayload instrument,
        String timeframe,
        Long sequenceNumber,
        String candleTime,
        String tradingDate,
        String sessionPhase,
        String open,
        String high,
        String low,
        String close,
        Long volume,
        Boolean isWarmup
) {
}
