package ru.antipin.strategy.application.state;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Потокобезопасное состояние жизненного цикла и телеметрии текущего экземпляра сервиса.
 */
public class ServiceRuntimeState {

    private final String instanceId = UUID.randomUUID().toString();
    private final String startedAt = Instant.now().toString();
    private final AtomicLong processedCandles = new AtomicLong(0);
    private final AtomicLong publishedRecommendations = new AtomicLong(0);
    private final AtomicReference<Long> lastProcessedSequenceNumber = new AtomicReference<>(null);
    private volatile boolean registered = false;
    private volatile boolean registrationRejected = false;

    public String getInstanceId() {
        return instanceId;
    }

    public String getStartedAt() {
        return startedAt;
    }

    public boolean isRegistered() {
        return registered;
    }

    public boolean isRegistrationRejected() {
        return registrationRejected;
    }

    public void markRegistered() {
        this.registered = true;
        this.registrationRejected = false;
    }

    public void markRejected() {
        this.registered = false;
        this.registrationRejected = true;
    }

    public void recordProcessedCandle(long sequenceNumber) {
        processedCandles.incrementAndGet();
        lastProcessedSequenceNumber.set(sequenceNumber);
    }

    public void incrementPublishedRecommendations() {
        publishedRecommendations.incrementAndGet();
    }

    public void restoreCounters(long restoredProcessedCandles, long restoredPublishedRecommendations, Long lastSequence) {
        processedCandles.set(restoredProcessedCandles);
        publishedRecommendations.set(restoredPublishedRecommendations);
        lastProcessedSequenceNumber.set(lastSequence);
    }

    public long getProcessedCandles() {
        return processedCandles.get();
    }

    public long getPublishedRecommendations() {
        return publishedRecommendations.get();
    }

    public Long getLastProcessedSequenceNumber() {
        return lastProcessedSequenceNumber.get();
    }
}
