package ru.antipin.strategy.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import ru.antipin.strategy.dto.ServiceHeartbeatPayload;
import ru.antipin.strategy.event.EventEnvelope;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class HeartbeatService {

    private static final Logger log = LoggerFactory.getLogger(HeartbeatService.class);
    private static final String HEARTBEAT_EVENT_TYPE = "account.service.heartbeat";
    private static final String STATUS_UP = "UP";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String heartbeatTopic;
    private final String secretKey;
    private final String accountId;
    private final String groupId;
    private final String strategyId;
    private final String serviceName;
    private final String version;
    private final String instanceId;
    private final String startedAt;
    private final AtomicLong processedCandles = new AtomicLong(0);
    private final AtomicLong publishedRecommendations = new AtomicLong(0);
    private final AtomicReference<Long> lastProcessedSequenceNumber = new AtomicReference<>(null);

    public HeartbeatService(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${app.kafka.topics.heartbeat}") String heartbeatTopic,
            @Value("${app.strategy.secret-key}") String secretKey,
            @Value("${app.strategy.account-id}") String accountId,
            @Value("${app.strategy.group-id}") String groupId,
            @Value("${app.strategy.strategy-id}") String strategyId,
            @Value("${app.service-name}") String serviceName,
            @Value("${app.version:1.0.0}") String version
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.heartbeatTopic = heartbeatTopic;
        this.secretKey = secretKey;
        this.accountId = accountId;
        this.groupId = groupId;
        this.strategyId = strategyId;
        this.serviceName = serviceName;
        this.version = version;
        this.instanceId = UUID.randomUUID().toString();
        this.startedAt = Instant.now().toString();
    }

    public void recordProcessedCandle(Long sequenceNumber) {
        processedCandles.incrementAndGet();
        if (sequenceNumber != null) {
            lastProcessedSequenceNumber.set(sequenceNumber);
        }
    }

    public void incrementProcessedCandles() {
        processedCandles.incrementAndGet();
    }

    public void incrementPublishedRecommendations() {
        publishedRecommendations.incrementAndGet();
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

    public String getInstanceId() {
        return instanceId;
    }

    @Scheduled(fixedRate = 5000, initialDelay = 3000)
    public void sendHeartbeat() {
        try {
            String sentAt = Instant.now().toString();
            ServiceHeartbeatPayload payload = new ServiceHeartbeatPayload(
                    secretKey,
                    accountId,
                    groupId,
                    strategyId,
                    serviceName,
                    instanceId,
                    STATUS_UP,
                    startedAt,
                    sentAt,
                    processedCandles.get(),
                    publishedRecommendations.get(),
                    lastProcessedSequenceNumber.get(),
                    Map.of("appVersion", version)
            );

            EventEnvelope<ServiceHeartbeatPayload> envelope = EventEnvelope.create(
                    HEARTBEAT_EVENT_TYPE,
                    "hb-" + accountId,
                    null,
                    serviceName,
                    payload
            );

            String json = objectMapper.writeValueAsString(envelope);
            kafkaTemplate.send(heartbeatTopic, accountId, json)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.warn("Не удалось доставить heartbeat в Kafka: {}", ex.getMessage());
                        } else {
                            log.debug("Heartbeat отправлен: instanceId={}, status={}, candles={}, recs={}, lastSeq={}",
                                    instanceId, STATUS_UP, payload.processedCandles(),
                                    payload.publishedRecommendations(), payload.lastProcessedSequenceNumber());
                        }
                    });
        } catch (Exception e) {
            log.warn("Ошибка при отправке heartbeat (сервис продолжает работу): {}", e.getMessage());
        }
    }
}
