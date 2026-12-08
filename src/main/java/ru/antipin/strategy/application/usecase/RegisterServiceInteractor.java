package ru.antipin.strategy.application.usecase;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.antipin.strategy.application.config.StrategySettings;
import ru.antipin.strategy.application.port.in.RegisterServiceUseCase;
import ru.antipin.strategy.application.port.out.RegistrationGatewayPort;
import ru.antipin.strategy.application.state.ServiceRuntimeState;

/**
 * Сценарий использования (Use Case): регистрация сервиса при старте и обработка ответа платформы.
 */
public class RegisterServiceInteractor implements RegisterServiceUseCase {

    private static final Logger log = LoggerFactory.getLogger(RegisterServiceInteractor.class);

    private final StrategySettings settings;
    private final ServiceRuntimeState runtimeState;
    private final RegistrationGatewayPort registrationGateway;

    public RegisterServiceInteractor(
            StrategySettings settings,
            ServiceRuntimeState runtimeState,
            RegistrationGatewayPort registrationGateway
    ) {
        this.settings = settings;
        this.runtimeState = runtimeState;
        this.registrationGateway = registrationGateway;
    }

    @Override
    public void registerOnStartup() {
        log.info("Запуск процесса регистрации сервиса {} на платформе...", settings.serviceName());
        try {
            registrationGateway.sendRegistrationRequest(settings);
        } catch (Exception e) {
            log.error("Не удалось отправить запрос регистрации в Kafka: {}", e.getMessage());
        }
    }

    @Override
    public void handleRegistrationResult(String accountId, String status, String serviceName, String reason) {
        if (!settings.accountId().equals(accountId)) {
            return;
        }
        if ("REGISTERED".equalsIgnoreCase(status)) {
            runtimeState.markRegistered();
            log.info("Успешная регистрация на платформе! Сервис {} авторизован. Причина: {}",
                    serviceName, reason);
        } else {
            runtimeState.markRejected();
            log.error("ОТКАЗ В РЕГИСТРАЦИИ! Статус: {}, Причина: {}", status, reason);
        }
    }
}
