package ru.antipin.strategy.infrastructure.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import ru.antipin.strategy.application.config.StrategySettings;
import ru.antipin.strategy.application.port.in.GetHealthUseCase;
import ru.antipin.strategy.application.port.in.ProcessCandleUseCase;
import ru.antipin.strategy.application.port.in.RegisterServiceUseCase;
import ru.antipin.strategy.application.port.in.SendHeartbeatUseCase;
import ru.antipin.strategy.application.port.out.HeartbeatPublisherPort;
import ru.antipin.strategy.application.port.out.RecommendationPublisherPort;
import ru.antipin.strategy.application.port.out.RegistrationGatewayPort;
import ru.antipin.strategy.application.state.ServiceRuntimeState;
import ru.antipin.strategy.application.usecase.GetHealthInteractor;
import ru.antipin.strategy.application.usecase.ProcessCandleInteractor;
import ru.antipin.strategy.application.usecase.RegisterServiceInteractor;
import ru.antipin.strategy.application.usecase.SendHeartbeatInteractor;

/**
 * Конфигурация DI (Composition Root): связывает чистые Use Case интерактор-бины
 * с инфраструктурными адаптерами Spring Boot и Kafka.
 */
@Configuration
@EnableScheduling
public class ApplicationConfig {

    @Bean
    public StrategySettings strategySettings(
            @Value("${app.strategy.secret-key}") String secretKey,
            @Value("${app.strategy.account-id}") String accountId,
            @Value("${app.strategy.account-name}") String accountName,
            @Value("${app.strategy.group-id}") String groupId,
            @Value("${app.strategy.strategy-id}") String strategyId,
            @Value("${app.strategy.strategy-name}") String strategyName,
            @Value("${app.service-name:antipin_service_for_dodeb}") String serviceName,
            @Value("${app.version:1.0.0}") String version
    ) {
        return new StrategySettings(
                secretKey,
                accountId,
                accountName,
                groupId,
                strategyId,
                strategyName,
                serviceName,
                version
        );
    }

    @Bean
    public ServiceRuntimeState serviceRuntimeState() {
        return new ServiceRuntimeState();
    }

    @Bean
    public ProcessCandleUseCase processCandleUseCase(
            ServiceRuntimeState runtimeState,
            RecommendationPublisherPort recommendationPublisherPort
    ) {
        return new ProcessCandleInteractor(runtimeState, recommendationPublisherPort);
    }

    @Bean
    public RegisterServiceUseCase registerServiceUseCase(
            StrategySettings settings,
            ServiceRuntimeState runtimeState,
            RegistrationGatewayPort registrationGatewayPort
    ) {
        return new RegisterServiceInteractor(settings, runtimeState, registrationGatewayPort);
    }

    @Bean
    public SendHeartbeatUseCase sendHeartbeatUseCase(
            StrategySettings settings,
            ServiceRuntimeState runtimeState,
            HeartbeatPublisherPort heartbeatPublisherPort
    ) {
        return new SendHeartbeatInteractor(settings, runtimeState, heartbeatPublisherPort);
    }

    @Bean
    public GetHealthUseCase getHealthUseCase(StrategySettings settings) {
        return new GetHealthInteractor(settings);
    }
}
