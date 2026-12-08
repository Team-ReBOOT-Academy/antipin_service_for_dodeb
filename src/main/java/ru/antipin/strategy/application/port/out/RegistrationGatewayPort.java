package ru.antipin.strategy.application.port.out;

import ru.antipin.strategy.application.config.StrategySettings;

/**
 * Выходной порт отправки запроса регистрации сервиса на платформе.
 */
public interface RegistrationGatewayPort {
    void sendRegistrationRequest(StrategySettings settings);
}
