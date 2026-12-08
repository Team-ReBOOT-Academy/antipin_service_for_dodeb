package ru.antipin.strategy.application.port.in;

/**
 * Входной порт (Use Case) отправки периодического сигнала состояния сервиса (Heartbeat).
 */
public interface SendHeartbeatUseCase {
    void sendHeartbeat();
}
