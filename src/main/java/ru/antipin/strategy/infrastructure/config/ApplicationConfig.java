package ru.antipin.strategy.infrastructure.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import ru.antipin.strategy.application.config.StrategySettings;
import ru.antipin.strategy.application.port.in.GetHealthUseCase;
import ru.antipin.strategy.application.port.in.ProcessCandleUseCase;
import ru.antipin.strategy.application.port.in.RegisterServiceUseCase;
import ru.antipin.strategy.application.port.in.RestoreStrategyStateUseCase;
import ru.antipin.strategy.application.port.in.SendHeartbeatUseCase;
import ru.antipin.strategy.application.port.out.DatabaseHealthPort;
import ru.antipin.strategy.application.port.out.HeartbeatPublisherPort;
import ru.antipin.strategy.application.port.out.RecommendationPublisherPort;
import ru.antipin.strategy.application.port.out.RegistrationGatewayPort;
import ru.antipin.strategy.application.port.out.StrategyStateRepository;
import ru.antipin.strategy.application.state.ServiceRuntimeState;
import ru.antipin.strategy.application.usecase.GetHealthInteractor;
import ru.antipin.strategy.application.usecase.ProcessCandleInteractor;
import ru.antipin.strategy.application.usecase.RegisterServiceInteractor;
import ru.antipin.strategy.application.usecase.RestoreStrategyStateInteractor;
import ru.antipin.strategy.application.usecase.SendHeartbeatInteractor;
import ru.antipin.strategy.domain.strategy.RsiReversalEngine;
import ru.antipin.strategy.domain.strategy.RsiStrategyParameters;

/**
 * Конфигурация DI (Composition Root): связывает чистые Use Case интерактор-бины
 * и параметры торговой стратегии с инфраструктурными адаптерами Spring Boot, PostgreSQL и Kafka.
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
    public RsiStrategyParameters rsiStrategyParameters(
            @Value("${app.strategy.rsi.period:14}") int rsiPeriod,
            @Value("${app.strategy.rsi.min-candles:15}") int minCandles,
            @Value("${app.strategy.rsi.window-size:50}") int windowSize,
            @Value("${app.strategy.rsi.oversold:30.0}") double oversoldThreshold,
            @Value("${app.strategy.rsi.overbought:70.0}") double overboughtThreshold,
            @Value("${app.strategy.rsi.lots-per-trade:1}") int lotsPerTrade,
            @Value("${app.strategy.rsi.allow-short:false}") boolean allowShort
    ) {
        return new RsiStrategyParameters(
                rsiPeriod,
                minCandles,
                windowSize,
                oversoldThreshold,
                overboughtThreshold,
                lotsPerTrade,
                allowShort
        );
    }

    @Bean
    public RsiReversalEngine rsiReversalEngine() {
        return new RsiReversalEngine();
    }

    @Bean
    public ServiceRuntimeState serviceRuntimeState() {
        return new ServiceRuntimeState();
    }

    @Bean
    public ProcessCandleUseCase processCandleUseCase(
            ServiceRuntimeState runtimeState,
            StrategyStateRepository strategyStateRepository,
            RsiReversalEngine rsiReversalEngine,
            RsiStrategyParameters rsiStrategyParameters,
            RecommendationPublisherPort recommendationPublisherPort
    ) {
        return new ProcessCandleInteractor(
                runtimeState,
                strategyStateRepository,
                rsiReversalEngine,
                rsiStrategyParameters,
                recommendationPublisherPort
        );
    }

    @Bean
    public RestoreStrategyStateUseCase restoreStrategyStateUseCase(
            StrategyStateRepository strategyStateRepository,
            ServiceRuntimeState runtimeState,
            RsiStrategyParameters rsiStrategyParameters
    ) {
        return new RestoreStrategyStateInteractor(
                strategyStateRepository,
                runtimeState,
                rsiStrategyParameters
        );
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
    public GetHealthUseCase getHealthUseCase(
            StrategySettings settings,
            DatabaseHealthPort databaseHealthPort
    ) {
        return new GetHealthInteractor(settings, databaseHealthPort);
    }
}
