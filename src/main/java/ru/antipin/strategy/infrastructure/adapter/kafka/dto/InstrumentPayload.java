package ru.antipin.strategy.infrastructure.adapter.kafka.dto;

public record InstrumentPayload(
        String ticker,
        String figi,
        String currency,
        Integer lotSize
) {
}
