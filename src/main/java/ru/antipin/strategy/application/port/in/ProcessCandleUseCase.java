package ru.antipin.strategy.application.port.in;

import ru.antipin.strategy.domain.model.Candle;
import ru.antipin.strategy.domain.model.Recommendation;

/**
 * Входной порт (Use Case) обработки закрытой рыночной свечи и формирования рекомендации.
 */
public interface ProcessCandleUseCase {
    Recommendation processCandle(Candle candle, long startNanos);
}
