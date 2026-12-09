package ru.antipin.strategy.infrastructure.adapter.out.persistence;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;
import ru.antipin.strategy.application.port.out.StrategyStateRepository;
import ru.antipin.strategy.domain.model.Candle;
import ru.antipin.strategy.domain.model.Recommendation;
import ru.antipin.strategy.domain.model.TradingSignal;
import ru.antipin.strategy.domain.strategy.RsiIndicatorState;
import ru.antipin.strategy.domain.strategy.RunInstrumentKey;
import ru.antipin.strategy.domain.strategy.StrategyStateKey;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * PostgreSQL-адаптер транзакционного хранения свечей, рекомендаций, состояний стратегии
 * и восстановления после перезапуска.
 */
@Repository
public class PostgresStrategyStateRepository implements StrategyStateRepository {

    private static final Logger log = LoggerFactory.getLogger(PostgresStrategyStateRepository.class);

    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;

    private final Map<StrategyStateKey, RsiIndicatorState> statesCache = new ConcurrentHashMap<>();
    private final Map<RunInstrumentKey, Long> lastSequenceCache = new ConcurrentHashMap<>();
    private final Map<RunInstrumentKey, Object> keyLocks = new ConcurrentHashMap<>();

    public PostgresStrategyStateRepository(
            JdbcTemplate jdbcTemplate,
            TransactionTemplate transactionTemplate,
            ObjectMapper objectMapper
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.transactionTemplate = transactionTemplate;
        this.objectMapper = objectMapper;
    }

    @Override
    public PersistenceResult evaluateAndPersistAtomically(
            Candle candle,
            int maxWindowSize,
            CandleEvaluator evaluator
    ) {
        RunInstrumentKey seqKey = new RunInstrumentKey(candle.runId(), candle.ticker());
        StrategyStateKey stateKey = new StrategyStateKey(candle.runId(), candle.ticker(), candle.tradingDate());
        Object lock = keyLocks.computeIfAbsent(seqKey, ignored -> new Object());

        synchronized (lock) {
            try {
                TxCommitPayload committed = transactionTemplate.execute(status -> {
                    Optional<Recommendation> existing = findExistingRecommendation(
                            candle.eventId(),
                            candle.runId(),
                            candle.ticker(),
                            candle.sequenceNumber()
                    );
                    if (existing.isPresent()) {
                        return new TxCommitPayload(existing.get(), null, null, true);
                    }

                    RsiIndicatorState baseState = getOrLoadState(stateKey, maxWindowSize);
                    RsiIndicatorState workingState = baseState.copy();

                    Long prevSeq = getOrLoadLastSequence(seqKey);
                    boolean sequenceGap = prevSeq != null && candle.sequenceNumber() != prevSeq + 1;
                    long updatedLastSeq = prevSeq == null
                            ? candle.sequenceNumber()
                            : Math.max(prevSeq, candle.sequenceNumber());

                    Recommendation evaluated = evaluator.evaluate(workingState, sequenceGap);

                    // 1. Сохраняем входную свечу ДО публикации рекомендации
                    insertIncomingCandle(candle);
                    // 2. Сохраняем рекомендацию с UNIQUE (source_event_id) и FK -> incoming_candles(event_id)
                    insertRecommendation(evaluated);
                    // 3. Сохраняем обновленное окно свечей и параметры состояния стратегии
                    upsertStrategyState(stateKey, workingState.toSnapshot());
                    // 4. Сохраняем последний обработанный sequenceNumber
                    upsertInstrumentSequence(seqKey, updatedLastSeq);

                    return new TxCommitPayload(evaluated, workingState, updatedLastSeq, false);
                });

                if (committed == null) {
                    throw new IllegalStateException("Транзакция обработки свечи не вернула результат");
                }

                if (!committed.duplicate()) {
                    statesCache.put(stateKey, committed.updatedState());
                    lastSequenceCache.put(seqKey, committed.updatedLastSeq());
                }

                return new PersistenceResult(committed.recommendation(), committed.duplicate());
            } catch (DuplicateKeyException dup) {
                log.info("Перехвачен конкурентный дубликат по ограничению уникальности БД для eventId={}, seq={}",
                        candle.eventId(), candle.sequenceNumber());
                Recommendation existing = findExistingRecommendation(
                        candle.eventId(),
                        candle.runId(),
                        candle.ticker(),
                        candle.sequenceNumber()
                ).orElseThrow(() -> dup);
                return new PersistenceResult(existing, true);
            }
        }
    }

    @Override
    public void markRecommendationPublished(String recommendationId) {
        try {
            jdbcTemplate.update(
                    "UPDATE recommendations SET published = TRUE WHERE recommendation_id = ?",
                    recommendationId
            );
        } catch (Exception e) {
            log.warn("Не удалось обновить флаг published для рекомендации {}: {}", recommendationId, e.getMessage());
        }
    }

    @Override
    public RecoverySummary restoreFromStorage(int maxWindowSize) {
        statesCache.clear();
        lastSequenceCache.clear();

        List<RestoredStateRow> stateRows = jdbcTemplate.query(
                """
                SELECT run_id, instrument, trading_date, close_window_csv, total_candles_seen, prev_close,
                       sum_initial_gain, sum_initial_loss, avg_gain, avg_loss, prev_rsi, current_rsi,
                       oversold_armed, min_rsi_in_zone, overbought_armed, max_rsi_in_zone, position_lots
                FROM strategy_states
                """,
                (rs, rowNum) -> mapStateRow(rs)
        );

        for (RestoredStateRow row : stateRows) {
            statesCache.put(row.key(), RsiIndicatorState.fromSnapshot(row.snapshot(), maxWindowSize));
        }

        jdbcTemplate.query(
                "SELECT run_id, instrument, last_sequence_number FROM instrument_sequences",
                rs -> {
                    RunInstrumentKey key = new RunInstrumentKey(
                            rs.getString("run_id"),
                            rs.getString("instrument")
                    );
                    lastSequenceCache.put(key, rs.getLong("last_sequence_number"));
                }
        );

        Long totalCandles = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM incoming_candles",
                Long.class
        );
        Long totalPublished = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM recommendations WHERE published = TRUE",
                Long.class
        );
        List<Long> lastSeqRows = jdbcTemplate.query(
                """
                SELECT sequence_number FROM incoming_candles
                ORDER BY received_at DESC, sequence_number DESC
                LIMIT 1
                """,
                (rs, rowNum) -> rs.getLong("sequence_number")
        );
        Long lastGlobalSeq = lastSeqRows.isEmpty() ? null : lastSeqRows.get(0);

        return new RecoverySummary(
                statesCache.size(),
                lastSequenceCache.size(),
                totalCandles != null ? totalCandles : 0L,
                totalPublished != null ? totalPublished : 0L,
                lastGlobalSeq
        );
    }

    @Override
    public RsiIndicatorState getOrCreateState(StrategyStateKey key, int maxWindowSize) {
        return getOrLoadState(key, maxWindowSize);
    }

    @Override
    public boolean checkAndUpdateSequenceGap(RunInstrumentKey key, long sequenceNumber) {
        Object lock = keyLocks.computeIfAbsent(key, ignored -> new Object());
        synchronized (lock) {
            Long prevSeq = getOrLoadLastSequence(key);
            boolean gap = prevSeq != null && sequenceNumber != prevSeq + 1;
            long updated = prevSeq == null ? sequenceNumber : Math.max(prevSeq, sequenceNumber);
            upsertInstrumentSequence(key, updated);
            lastSequenceCache.put(key, updated);
            return gap;
        }
    }

    private RsiIndicatorState getOrLoadState(StrategyStateKey key, int maxWindowSize) {
        RsiIndicatorState cached = statesCache.get(key);
        if (cached != null) {
            return cached;
        }
        List<RestoredStateRow> rows = jdbcTemplate.query(
                """
                SELECT run_id, instrument, trading_date, close_window_csv, total_candles_seen, prev_close,
                       sum_initial_gain, sum_initial_loss, avg_gain, avg_loss, prev_rsi, current_rsi,
                       oversold_armed, min_rsi_in_zone, overbought_armed, max_rsi_in_zone, position_lots
                FROM strategy_states
                WHERE run_id = ? AND instrument = ? AND trading_date = ?
                """,
                (rs, rowNum) -> mapStateRow(rs),
                key.runId(), key.instrument(), key.tradingDate()
        );
        if (!rows.isEmpty()) {
            RsiIndicatorState restored = RsiIndicatorState.fromSnapshot(rows.get(0).snapshot(), maxWindowSize);
            statesCache.put(key, restored);
            return restored;
        }
        RsiIndicatorState fresh = new RsiIndicatorState(maxWindowSize);
        statesCache.put(key, fresh);
        return fresh;
    }

    private Long getOrLoadLastSequence(RunInstrumentKey key) {
        Long cached = lastSequenceCache.get(key);
        if (cached != null) {
            return cached;
        }
        List<Long> rows = jdbcTemplate.query(
                "SELECT last_sequence_number FROM instrument_sequences WHERE run_id = ? AND instrument = ?",
                (rs, rowNum) -> rs.getLong("last_sequence_number"),
                key.runId(), key.instrument()
        );
        if (!rows.isEmpty()) {
            lastSequenceCache.put(key, rows.get(0));
            return rows.get(0);
        }
        return null;
    }

    private Optional<Recommendation> findExistingRecommendation(
            String eventId,
            String runId,
            String instrument,
            long sequenceNumber
    ) {
        List<Recommendation> found = jdbcTemplate.query(
                """
                SELECT r.recommendation_id, r.source_event_id, r.correlation_id, r.causation_id,
                       r.run_id, r.instrument, r.sequence_number, r.signal, r.confidence,
                       r.suggested_quantity, r.data_quality, r.reason, r.processing_time_ms, r.metadata_json
                FROM recommendations r
                JOIN incoming_candles c ON r.source_event_id = c.event_id
                WHERE c.event_id = ?
                   OR (c.run_id = ? AND c.instrument = ? AND c.sequence_number = ?)
                LIMIT 1
                """,
                (rs, rowNum) -> mapRecommendationRow(rs),
                eventId, runId, instrument, sequenceNumber
        );
        return found.isEmpty() ? Optional.empty() : Optional.of(found.get(0));
    }

    private void insertIncomingCandle(Candle candle) {
        jdbcTemplate.update(
                """
                INSERT INTO incoming_candles (
                    event_id, correlation_id, run_id, market_group_id, instrument, currency, lot_size,
                    timeframe, sequence_number, candle_time, trading_date, session_phase,
                    open_price, high_price, low_price, close_price, volume, is_warmup
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                candle.eventId(),
                candle.correlationId(),
                candle.runId(),
                candle.marketGroupId(),
                candle.ticker(),
                candle.currency(),
                candle.lotSize(),
                candle.timeframe(),
                candle.sequenceNumber(),
                candle.candleTime(),
                candle.tradingDate(),
                candle.sessionPhase().name(),
                candle.open(),
                candle.high(),
                candle.low(),
                candle.close(),
                candle.volume(),
                candle.warmup()
        );
    }

    private void insertRecommendation(Recommendation rec) {
        String metadataJson = serializeMetadata(rec.metadata());
        jdbcTemplate.update(
                """
                INSERT INTO recommendations (
                    recommendation_id, source_event_id, correlation_id, causation_id,
                    run_id, instrument, sequence_number, signal, confidence,
                    suggested_quantity, data_quality, reason, processing_time_ms, metadata_json, published
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, FALSE)
                """,
                rec.recommendationId(),
                rec.sourceEventId(),
                rec.correlationId(),
                rec.causationId(),
                rec.runId(),
                rec.instrument(),
                rec.sequenceNumber(),
                rec.signal().name(),
                rec.confidence(),
                rec.suggestedQuantity(),
                rec.dataQuality(),
                rec.reason(),
                rec.processingTimeMs(),
                metadataJson
        );
    }

    private void upsertStrategyState(StrategyStateKey key, RsiIndicatorState.Snapshot snapshot) {
        String windowCsv = snapshot.closeWindow().stream()
                .map(BigDecimal::toPlainString)
                .collect(Collectors.joining(","));

        int updated = jdbcTemplate.update(
                """
                UPDATE strategy_states
                SET close_window_csv = ?,
                    total_candles_seen = ?,
                    prev_close = ?,
                    sum_initial_gain = ?,
                    sum_initial_loss = ?,
                    avg_gain = ?,
                    avg_loss = ?,
                    prev_rsi = ?,
                    current_rsi = ?,
                    oversold_armed = ?,
                    min_rsi_in_zone = ?,
                    overbought_armed = ?,
                    max_rsi_in_zone = ?,
                    position_lots = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE run_id = ? AND instrument = ? AND trading_date = ?
                """,
                windowCsv,
                snapshot.totalCandlesSeen(),
                snapshot.prevClose(),
                snapshot.sumInitialGain(),
                snapshot.sumInitialLoss(),
                snapshot.avgGain(),
                snapshot.avgLoss(),
                snapshot.prevRsi(),
                snapshot.currentRsi(),
                snapshot.oversoldArmed(),
                snapshot.minRsiInZone(),
                snapshot.overboughtArmed(),
                snapshot.maxRsiInZone(),
                snapshot.positionLots(),
                key.runId(),
                key.instrument(),
                key.tradingDate()
        );

        if (updated == 0) {
            jdbcTemplate.update(
                    """
                    INSERT INTO strategy_states (
                        run_id, instrument, trading_date, close_window_csv, total_candles_seen, prev_close,
                        sum_initial_gain, sum_initial_loss, avg_gain, avg_loss, prev_rsi, current_rsi,
                        oversold_armed, min_rsi_in_zone, overbought_armed, max_rsi_in_zone, position_lots
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    key.runId(),
                    key.instrument(),
                    key.tradingDate(),
                    windowCsv,
                    snapshot.totalCandlesSeen(),
                    snapshot.prevClose(),
                    snapshot.sumInitialGain(),
                    snapshot.sumInitialLoss(),
                    snapshot.avgGain(),
                    snapshot.avgLoss(),
                    snapshot.prevRsi(),
                    snapshot.currentRsi(),
                    snapshot.oversoldArmed(),
                    snapshot.minRsiInZone(),
                    snapshot.overboughtArmed(),
                    snapshot.maxRsiInZone(),
                    snapshot.positionLots()
            );
        }
    }

    private void upsertInstrumentSequence(RunInstrumentKey key, long sequenceNumber) {
        int updated = jdbcTemplate.update(
                """
                UPDATE instrument_sequences
                SET last_sequence_number = ?, updated_at = CURRENT_TIMESTAMP
                WHERE run_id = ? AND instrument = ?
                """,
                sequenceNumber, key.runId(), key.instrument()
        );
        if (updated == 0) {
            jdbcTemplate.update(
                    """
                    INSERT INTO instrument_sequences (run_id, instrument, last_sequence_number)
                    VALUES (?, ?, ?)
                    """,
                    key.runId(), key.instrument(), sequenceNumber
            );
        }
    }

    private RestoredStateRow mapStateRow(ResultSet rs) throws SQLException {
        StrategyStateKey key = new StrategyStateKey(
                rs.getString("run_id"),
                rs.getString("instrument"),
                rs.getString("trading_date")
        );
        String csv = rs.getString("close_window_csv");
        List<BigDecimal> window = (csv == null || csv.isBlank())
                ? List.of()
                : Arrays.stream(csv.split(","))
                        .map(String::trim)
                        .filter(s -> !s.isEmpty())
                        .map(BigDecimal::new)
                        .toList();

        Double prevRsi = rs.getObject("prev_rsi") != null ? rs.getDouble("prev_rsi") : null;
        Double currentRsi = rs.getObject("current_rsi") != null ? rs.getDouble("current_rsi") : null;

        RsiIndicatorState.Snapshot snapshot = new RsiIndicatorState.Snapshot(
                window,
                rs.getInt("total_candles_seen"),
                rs.getBigDecimal("prev_close"),
                rs.getDouble("sum_initial_gain"),
                rs.getDouble("sum_initial_loss"),
                rs.getDouble("avg_gain"),
                rs.getDouble("avg_loss"),
                prevRsi,
                currentRsi,
                rs.getBoolean("oversold_armed"),
                rs.getDouble("min_rsi_in_zone"),
                rs.getBoolean("overbought_armed"),
                rs.getDouble("max_rsi_in_zone"),
                rs.getInt("position_lots")
        );
        return new RestoredStateRow(key, snapshot);
    }

    private Recommendation mapRecommendationRow(ResultSet rs) throws SQLException {
        Map<String, Object> metadata = deserializeMetadata(rs.getString("metadata_json"));
        return new Recommendation(
                rs.getString("recommendation_id"),
                rs.getString("source_event_id"),
                rs.getString("correlation_id"),
                rs.getString("causation_id"),
                rs.getString("run_id"),
                rs.getString("instrument"),
                rs.getLong("sequence_number"),
                TradingSignal.valueOf(rs.getString("signal")),
                rs.getDouble("confidence"),
                rs.getInt("suggested_quantity"),
                rs.getString("data_quality"),
                rs.getString("reason"),
                rs.getLong("processing_time_ms"),
                metadata
        );
    }

    private String serializeMetadata(Map<String, Object> metadata) {
        try {
            return objectMapper.writeValueAsString(metadata != null ? metadata : Collections.emptyMap());
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Ошибка сериализации metadata рекомендации", e);
        }
    }

    private Map<String, Object> deserializeMetadata(String json) {
        if (json == null || json.isBlank()) {
            return Collections.emptyMap();
        }
        try {
            return objectMapper.readValue(json, new TypeReference<>() {});
        } catch (JsonProcessingException e) {
            return Collections.emptyMap();
        }
    }

    private record RestoredStateRow(StrategyStateKey key, RsiIndicatorState.Snapshot snapshot) {
    }

    private record TxCommitPayload(
            Recommendation recommendation,
            RsiIndicatorState updatedState,
            Long updatedLastSeq,
            boolean duplicate
    ) {
    }
}
