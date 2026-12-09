package ru.antipin.strategy;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import ru.antipin.strategy.infrastructure.config.DotenvLoader;

@SpringBootApplication
public class TradingStrategyApplication {

    public static void main(String[] args) {
        DotenvLoader.loadIfPresent();
        SpringApplication.run(TradingStrategyApplication.class, args);
    }
}