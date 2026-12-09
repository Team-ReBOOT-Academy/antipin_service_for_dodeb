package ru.antipin.strategy.infrastructure.adapter.kafka;

/**
 * Единый источник типов событий платформы и версии схемы сообщений (Главы 5–8 документации).
 */
public final class KafkaEventTypes {

    public static final String SCHEMA_VERSION = "1.0";

    public static final String MARKET_CANDLE_CLOSED = "market.candle.closed";
    public static final String REGISTRATION_REQUEST = "account.registration.request";
    public static final String SERVICE_HEARTBEAT = "account.service.heartbeat";
    public static final String RECOMMENDATION_CREATED = "strategy.recommendation.created";

    private KafkaEventTypes() {
    }
}
