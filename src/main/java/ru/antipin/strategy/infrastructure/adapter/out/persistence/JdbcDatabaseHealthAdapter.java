package ru.antipin.strategy.infrastructure.adapter.out.persistence;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import ru.antipin.strategy.application.port.out.DatabaseHealthPort;

/**
 * Выходной адаптер проверки доступности соединения с БД без раскрытия секретов.
 */
@Component
public class JdbcDatabaseHealthAdapter implements DatabaseHealthPort {

    private final JdbcTemplate jdbcTemplate;

    public JdbcDatabaseHealthAdapter(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public boolean isDatabaseUp() {
        try {
            Integer probe = jdbcTemplate.queryForObject("SELECT 1", Integer.class);
            return probe != null && probe == 1;
        } catch (Exception ignored) {
            return false;
        }
    }
}
