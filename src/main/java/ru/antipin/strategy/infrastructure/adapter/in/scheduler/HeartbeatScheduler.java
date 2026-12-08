package ru.antipin.strategy.infrastructure.adapter.in.scheduler;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ru.antipin.strategy.application.port.in.SendHeartbeatUseCase;

/**
 * Входной адаптер планировщика: запускает отправку сигнала состояния каждые 5 секунд.
 */
@Component
public class HeartbeatScheduler {

    private final SendHeartbeatUseCase sendHeartbeatUseCase;

    public HeartbeatScheduler(SendHeartbeatUseCase sendHeartbeatUseCase) {
        this.sendHeartbeatUseCase = sendHeartbeatUseCase;
    }

    @Scheduled(fixedRate = 5000, initialDelay = 3000)
    public void triggerHeartbeat() {
        sendHeartbeatUseCase.sendHeartbeat();
    }
}
