package ru.antipin.strategy.application.port.out;

/**
 * Выходной порт проверки доступности реляционной базы данных для эндпоинта /health.
 */
public interface DatabaseHealthPort {
    boolean isDatabaseUp();
}
