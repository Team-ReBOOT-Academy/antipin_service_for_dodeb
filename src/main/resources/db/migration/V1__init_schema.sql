-- V1__init_schema.sql
-- Версионируемая миграция схемы БД сервиса торговой стратегии (Практика 5)

-- 1. Таблица принятых входных событий свечей (сохраняется ДО публикации рекомендации)
CREATE TABLE incoming_candles (
    event_id        VARCHAR(128)             NOT NULL,
    correlation_id  VARCHAR(256)             NOT NULL,
    run_id          VARCHAR(128)             NOT NULL,
    market_group_id VARCHAR(64)              NOT NULL,
    instrument      VARCHAR(64)              NOT NULL,
    currency        VARCHAR(16)              NOT NULL,
    lot_size        INT                      NOT NULL,
    timeframe       VARCHAR(32)              NOT NULL,
    sequence_number BIGINT                   NOT NULL,
    candle_time     VARCHAR(64)              NOT NULL,
    trading_date    VARCHAR(32)              NOT NULL,
    session_phase   VARCHAR(32)              NOT NULL,
    open_price      NUMERIC(24, 9)           NOT NULL,
    high_price      NUMERIC(24, 9)           NOT NULL,
    low_price       NUMERIC(24, 9)           NOT NULL,
    close_price     NUMERIC(24, 9)           NOT NULL,
    volume          BIGINT                   NOT NULL,
    is_warmup       BOOLEAN                  NOT NULL,
    received_at     TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_incoming_candles PRIMARY KEY (event_id),
    CONSTRAINT uq_incoming_candles_run_inst_seq UNIQUE (run_id, instrument, sequence_number)
);

CREATE INDEX idx_incoming_candles_run_inst ON incoming_candles (run_id, instrument, trading_date);

-- 2. Таблица сформированных торговых рекомендаций (связана с исходной свечой по уникальному source_event_id)
CREATE TABLE recommendations (
    recommendation_id  VARCHAR(128)             NOT NULL,
    source_event_id    VARCHAR(128)             NOT NULL,
    correlation_id     VARCHAR(256)             NOT NULL,
    causation_id       VARCHAR(128)             NOT NULL,
    run_id             VARCHAR(128)             NOT NULL,
    instrument         VARCHAR(64)              NOT NULL,
    sequence_number    BIGINT                   NOT NULL,
    signal             VARCHAR(16)              NOT NULL,
    confidence         DOUBLE PRECISION         NOT NULL,
    suggested_quantity INT                      NOT NULL,
    data_quality       VARCHAR(32)              NOT NULL,
    reason             TEXT                     NOT NULL,
    processing_time_ms BIGINT                   NOT NULL,
    metadata_json      TEXT                     NOT NULL,
    published          BOOLEAN                  NOT NULL DEFAULT FALSE,
    created_at         TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_recommendations PRIMARY KEY (recommendation_id),
    CONSTRAINT uq_recommendations_source_event UNIQUE (source_event_id),
    CONSTRAINT fk_recommendations_source_event FOREIGN KEY (source_event_id)
        REFERENCES incoming_candles (event_id)
);

CREATE INDEX idx_recommendations_run_inst_seq ON recommendations (run_id, instrument, sequence_number);

-- 3. Таблица состояния алгоритма RSI Reversal и окна свечей по (run_id, instrument, trading_date)
CREATE TABLE strategy_states (
    run_id              VARCHAR(128)             NOT NULL,
    instrument          VARCHAR(64)              NOT NULL,
    trading_date        VARCHAR(32)              NOT NULL,
    close_window_csv    TEXT                     NOT NULL,
    total_candles_seen  INT                      NOT NULL,
    prev_close          NUMERIC(24, 9),
    sum_initial_gain    DOUBLE PRECISION         NOT NULL,
    sum_initial_loss    DOUBLE PRECISION         NOT NULL,
    avg_gain            DOUBLE PRECISION         NOT NULL,
    avg_loss            DOUBLE PRECISION         NOT NULL,
    prev_rsi            DOUBLE PRECISION,
    current_rsi         DOUBLE PRECISION,
    oversold_armed      BOOLEAN                  NOT NULL,
    min_rsi_in_zone     DOUBLE PRECISION         NOT NULL,
    overbought_armed    BOOLEAN                  NOT NULL,
    max_rsi_in_zone     DOUBLE PRECISION         NOT NULL,
    position_lots       INT                      NOT NULL,
    updated_at          TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_strategy_states PRIMARY KEY (run_id, instrument, trading_date)
);

-- 4. Таблица последнего обработанного sequenceNumber по (run_id, instrument)
CREATE TABLE instrument_sequences (
    run_id               VARCHAR(128)             NOT NULL,
    instrument           VARCHAR(64)              NOT NULL,
    last_sequence_number BIGINT                   NOT NULL,
    updated_at           TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_instrument_sequences PRIMARY KEY (run_id, instrument)
);
