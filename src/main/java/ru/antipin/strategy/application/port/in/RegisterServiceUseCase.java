package ru.antipin.strategy.application.port.in;

/**
 * Входной порт (Use Case) регистрации сервиса на платформе и обработки результата регистрации.
 */
public interface RegisterServiceUseCase {
    void registerOnStartup();

    void handleRegistrationResult(String accountId, String status, String serviceName, String reason);
}
