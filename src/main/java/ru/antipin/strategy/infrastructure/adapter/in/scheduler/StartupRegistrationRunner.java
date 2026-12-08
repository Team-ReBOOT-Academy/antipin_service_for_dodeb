package ru.antipin.strategy.infrastructure.adapter.in.scheduler;

import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import ru.antipin.strategy.application.port.in.RegisterServiceUseCase;

/**
 * Входной адаптер жизненного цикла Spring: инициирует регистрацию при старте приложения.
 */
@Component
public class StartupRegistrationRunner {

    private final RegisterServiceUseCase registerServiceUseCase;

    public StartupRegistrationRunner(RegisterServiceUseCase registerServiceUseCase) {
        this.registerServiceUseCase = registerServiceUseCase;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        registerServiceUseCase.registerOnStartup();
    }
}
