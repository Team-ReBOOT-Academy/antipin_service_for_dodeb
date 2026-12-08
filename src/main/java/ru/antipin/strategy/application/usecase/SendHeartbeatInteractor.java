package ru.antipin.strategy.application.usecase;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.antipin.strategy.application.config.StrategySettings;
import ru.antipin.strategy.application.port.in.SendHeartbeatUseCase;
import ru.antipin.strategy.application.port.out.HeartbeatPublisherPort;
import ru.antipin.strategy.application.state.ServiceRuntimeState;
import ru.antipin.strategy.domain.model.ServiceHeartbeat;

import java.time.Instant;
import java.util.Map;

/**
 * Сценарий использования (Use Case): формирование и отправка периодического сигнала состояния (Heartbeat).
 */
public class SendHeartbeatInteractor implements SendHeartbeatUseCase {

    private static final Logger log = LoggerFactory.getLogger(SendHeartbeatInteractor.class);
    private static final String STATUS_UP = "UP";

    private final StrategySettings settings;
    private final ServiceRuntimeState runtimeState;
    private final HeartbeatPublisherPort heartbeatPublisher;

    public SendHeartbeatInteractor(
            StrategySettings settings,
            ServiceRuntimeState runtimeState,
            HeartbeatPublisherPort heartbeatPublisher
    ) {
        this.settings = settings;
        this.runtimeState = runtimeState;
        this.heartbeatPublisher = heartbeatPublisher;
    }

    @Override
    public void sendHeartbeat() {
        try {
            ServiceHeartbeat heartbeat = new ServiceHeartbeat(
                    runtimeState.getInstanceId(),
                    STATUS_UP,
                    runtimeState.getStartedAt(),
                    Instant.now().toString(),
                    runtimeState.getProcessedCandles(),
                    runtimeState.getPublishedRecommendations(),
                    runtimeState.getLastProcessedSequenceNumber(),
                    Map.of("appVersion", settings.version())
            );
            heartbeatPublisher.publish(heartbeat);
        } catch (Exception e) {
            log.warn("Ошибка при отправке heartbeat (сервис продолжает работу): {}", e.getMessage());
        }
    }
}
