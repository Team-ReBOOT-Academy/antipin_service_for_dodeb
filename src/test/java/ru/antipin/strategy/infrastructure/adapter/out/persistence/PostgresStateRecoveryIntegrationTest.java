package ru.antipin.strategy.infrastructure.adapter.out.persistence;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import ru.antipin.strategy.application.port.out.StrategyStateRepository;
import ru.antipin.strategy.application.state.ServiceRuntimeState;
import ru.antipin.strategy.application.usecase.ProcessCandleInteractor;
import ru.antipin.strategy.application.usecase.RestoreStrategyStateInteractor;
import ru.antipin.strategy.domain.model.Candle;
import ru.antipin.strategy.domain.model.Recommendation;
import ru.antipin.strategy.domain.model.SessionPhase;
import ru.antipin.strategy.domain.model.TradingSignal;
import ru.antipin.strategy.domain.strategy.RsiReversalEngine;
import ru.antipin.strategy.domain.strategy.RsiStrategyParameters;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Интеграционный тест Практики 5:
 * использует живой контейнер PostgreSQL 16 (в изолированной схеме integration_test)
 * либо fallback на H2 (MODE=PostgreSQL) в автономной среде без Docker.
 * Проверяет создание пустой схемы только миграциями Flyway, транзакционное сохранение,
 * уникальность sourceEventId, связь рекомендаций с исходными событиями, восстановление после перезапуска
 * и дедупликацию повторно доставленной последней свечи.
 */
class PostgresStateRecoveryIntegrationTest {

    private static final Logger log = LoggerFactory.getLogger(PostgresStateRecoveryIntegrationTest.class);
    private static final String TEST_SCHEMA = "integration_test";

    private DataSource dataSource;
    private JdbcTemplate jdbcTemplate;
    private TransactionTemplate transactionTemplate;
    private String activeSchema;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final RsiStrategyParameters params = RsiStrategyParameters.defaults();

    @BeforeEach
    void setUp() {
        String pgHost = System.getenv().getOrDefault("DB_HOST", "localhost");
        String pgPort = System.getenv().getOrDefault("DB_PORT", "5433");
        String pgDb = System.getenv().getOrDefault("POSTGRES_DB", "strategy_db");
        String pgUser = System.getenv().getOrDefault("POSTGRES_USER", "strategy_user");
        String pgPass = System.getenv().getOrDefault("POSTGRES_PASSWORD", "strategy_pass");
        String pgProbeUrl = "jdbc:postgresql://" + pgHost + ":" + pgPort + "/" + pgDb;

        if (isPostgresReachable(pgProbeUrl, pgUser, pgPass)) {
            DriverManagerDataSource ds = new DriverManagerDataSource();
            ds.setDriverClassName("org.postgresql.Driver");
            ds.setUrl(pgProbeUrl + "?currentSchema=" + TEST_SCHEMA);
            ds.setUsername(pgUser);
            ds.setPassword(pgPass);
            this.dataSource = ds;
            this.activeSchema = TEST_SCHEMA;
            log.info("Интеграционный тест подключен к реальному PostgreSQL: {} (схема {})", pgProbeUrl, TEST_SCHEMA);

            Flyway flyway = Flyway.configure()
                    .dataSource(dataSource)
                    .schemas(TEST_SCHEMA)
                    .defaultSchema(TEST_SCHEMA)
                    .locations("classpath:db/migration")
                    .cleanDisabled(false)
                    .load();
            flyway.clean();
            flyway.migrate();
        } else {
            String memDbName = "pg_recovery_" + UUID.randomUUID().toString().replace("-", "");
            DriverManagerDataSource ds = new DriverManagerDataSource();
            ds.setDriverClassName("org.h2.Driver");
            ds.setUrl("jdbc:h2:mem:" + memDbName + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1");
            ds.setUsername("sa");
            ds.setPassword("");
            this.dataSource = ds;
            this.activeSchema = "public";
            log.info("Локальный PostgreSQL недоступен — интеграционный тест запущен на H2 (MODE=PostgreSQL)");

            Flyway.configure()
                    .dataSource(dataSource)
                    .locations("classpath:db/migration")
                    .load()
                    .migrate();
        }

        this.jdbcTemplate = new JdbcTemplate(dataSource);
        this.transactionTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    }

    @Test
    void shouldCreateSchemaStrictlyViaFlywayMigrations() {
        Integer appliedMigrations = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM flyway_schema_history WHERE success = TRUE",
                Integer.class
        );
        assertNotNull(appliedMigrations);
        assertTrue(appliedMigrations >= 1);

        for (String table : List.of("incoming_candles", "recommendations", "strategy_states", "instrument_sequences")) {
            Integer exists = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE LOWER(table_schema) = LOWER(?) AND LOWER(table_name) = LOWER(?)",
                    Integer.class,
                    activeSchema,
                    table
            );
            assertEquals(1, exists, "Таблица " + table + " должна быть создана миграцией Flyway");
        }
    }

    @Test
    void shouldRecoverStateAfterRestartIgnoreRedeliveredLastCandleAndContinueCalculation() {
        // === ЭТАП 1: Первый экземпляр сервиса обрабатывает 15 падающих свечей во время активного прогона ===
        PostgresStrategyStateRepository repoBeforeRestart =
                new PostgresStrategyStateRepository(jdbcTemplate, transactionTemplate, objectMapper);
        ServiceRuntimeState runtimeBeforeRestart = new ServiceRuntimeState();
        runtimeBeforeRestart.markRegistered();
        List<Recommendation> publishedBeforeRestart = new ArrayList<>();

        ProcessCandleInteractor instance1 = new ProcessCandleInteractor(
                runtimeBeforeRestart,
                repoBeforeRestart,
                new RsiReversalEngine(),
                params,
                (rec, onSuccess) -> {
                    publishedBeforeRestart.add(rec);
                    if (onSuccess != null) {
                        onSuccess.run();
                    }
                }
        );

        Candle candle15 = null;
        for (int i = 1; i <= 15; i++) {
            Candle c = buildCandle("run-active-5", "SBER", "2026-04-01", i, 100.0 - (i - 1));
            if (i == 15) {
                candle15 = c;
            }
            Recommendation rec = instance1.processCandle(c, System.nanoTime());
            assertEquals(TradingSignal.HOLD, rec.signal());
        }
        assertNotNull(candle15);
        assertEquals(15, publishedBeforeRestart.size());

        // === ЭТАП 2: Симуляция перезапуска сервиса (полностью чистая оперативная память) ===
        PostgresStrategyStateRepository repoAfterRestart =
                new PostgresStrategyStateRepository(jdbcTemplate, transactionTemplate, objectMapper);
        ServiceRuntimeState runtimeAfterRestart = new ServiceRuntimeState();
        runtimeAfterRestart.markRegistered();
        List<Recommendation> publishedAfterRestart = new ArrayList<>();

        RestoreStrategyStateInteractor restoreInteractor = new RestoreStrategyStateInteractor(
                repoAfterRestart,
                runtimeAfterRestart,
                params
        );
        StrategyStateRepository.RecoverySummary recovery = restoreInteractor.restoreOnStartup();

        assertEquals(1, recovery.restoredStatesCount());
        assertEquals(1, recovery.restoredSequencesCount());
        assertEquals(15L, recovery.totalProcessedCandles());
        assertEquals(15L, recovery.totalPublishedRecommendations());
        assertEquals(15L, recovery.lastProcessedSequenceNumber());
        assertEquals(15L, runtimeAfterRestart.getLastProcessedSequenceNumber());

        ProcessCandleInteractor instance2 = new ProcessCandleInteractor(
                runtimeAfterRestart,
                repoAfterRestart,
                new RsiReversalEngine(),
                params,
                (rec, onSuccess) -> {
                    publishedAfterRestart.add(rec);
                    if (onSuccess != null) {
                        onSuccess.run();
                    }
                }
        );

        // === ЭТАП 3: Повторная доставка последней свечи (seq=15) после перезапуска ===
        Recommendation duplicateResult = instance2.processCandle(candle15, System.nanoTime());
        assertEquals(publishedBeforeRestart.get(14).recommendationId(), duplicateResult.recommendationId());
        assertTrue(publishedAfterRestart.isEmpty(), "Повторная доставка свечи НЕ должна публиковать вторую рекомендацию");

        // Даже повторная доставка с другим eventId, но тем же (runId, instrument, sequenceNumber) отклоняется
        Candle sameSeqNewEventId = new Candle(
                "evt-duplicate-repackaged-15",
                candle15.correlationId(),
                candle15.runId(),
                candle15.marketGroupId(),
                candle15.ticker(),
                candle15.currency(),
                candle15.lotSize(),
                candle15.timeframe(),
                candle15.sequenceNumber(),
                candle15.candleTime(),
                candle15.tradingDate(),
                candle15.sessionPhase(),
                candle15.open(),
                candle15.high(),
                candle15.low(),
                candle15.close(),
                candle15.volume(),
                candle15.warmup()
        );
        instance2.processCandle(sameSeqNewEventId, System.nanoTime());
        assertTrue(publishedAfterRestart.isEmpty());
        assertEquals(15, countRows("recommendations"));

        // === ЭТАП 4: Приход следующей новой свечи (seq=16, разворот вверх 86.0 -> 87.5) ===
        // Благодаря восстановленному окну из 15 свечей и RSI=0.0 сервис НЕ уходит в повторный прогрев,
        // а сразу генерирует BUY со статусом качества данных OK (16 = 15 + 1)!
        Candle candle16 = buildCandle("run-active-5", "SBER", "2026-04-01", 16, 87.5);
        Recommendation buyAfterRestart = instance2.processCandle(candle16, System.nanoTime());

        assertEquals(TradingSignal.BUY, buyAfterRestart.signal());
        assertEquals("OK", buyAfterRestart.dataQuality());
        assertEquals(1, buyAfterRestart.suggestedQuantity());
        assertEquals(1, publishedAfterRestart.size());
        assertEquals(16, countRows("incoming_candles"));
        assertEquals(16, countRows("recommendations"));

        // === ЭТАП 5: Проверка связи каждой сохраненной рекомендации с исходным событием ===
        Integer linkedCount = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM recommendations r
                JOIN incoming_candles c ON r.source_event_id = c.event_id
                WHERE r.run_id = 'run-active-5' AND r.instrument = 'SBER'
                """,
                Integer.class
        );
        assertEquals(16, linkedCount, "Каждая сохраненная рекомендация должна быть связана с исходной свечой");

        // === ЭТАП 6: Проверка уникальности source_event_id на уровне ограничения СУБД ===
        assertThrows(DuplicateKeyException.class, () -> jdbcTemplate.update(
                """
                INSERT INTO recommendations (
                    recommendation_id, source_event_id, correlation_id, causation_id,
                    run_id, instrument, sequence_number, signal, confidence,
                    suggested_quantity, data_quality, reason, processing_time_ms, metadata_json, published
                ) VALUES ('rec-dup-test', ?, 'corr', 'caus', 'run-active-5', 'SBER', 16, 'HOLD', 0.0, 0, 'OK', 'dup', 1, '{}', FALSE)
                """,
                candle16.eventId()
        ));
    }

    private boolean isPostgresReachable(String url, String user, String password) {
        try (Connection ignored = DriverManager.getConnection(url, user, password)) {
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private int countRows(String table) {
        Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
        return count != null ? count : 0;
    }

    private Candle buildCandle(String runId, String ticker, String tradingDate, long seq, double close) {
        BigDecimal price = BigDecimal.valueOf(close);
        return new Candle(
                "evt-" + runId + "-" + ticker + "-" + seq,
                "corr-" + runId + "-" + ticker + "-" + seq,
                runId,
                "market",
                ticker,
                "RUB",
                10,
                "1m",
                seq,
                tradingDate + "T10:15:00Z",
                tradingDate,
                SessionPhase.MAIN_SESSION,
                price,
                price,
                price,
                price,
                10000L,
                false
        );
    }
}
