package ru.antipin.strategy.application.port.out;

import ru.antipin.strategy.domain.model.ServiceHeartbeat;

/**
 * Выходной порт отправки периодического сигнала состояния сервиса (Heartbeat).
 */
public interface HeartbeatPublisherPort {
    void publish(ServiceHeartbeat heartbeat);
}
