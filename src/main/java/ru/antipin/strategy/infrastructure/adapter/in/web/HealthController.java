package ru.antipin.strategy.infrastructure.adapter.in.web;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.antipin.strategy.application.port.in.GetHealthUseCase;
import ru.antipin.strategy.domain.model.HealthReport;
import ru.antipin.strategy.infrastructure.adapter.in.web.dto.ComponentStatus;
import ru.antipin.strategy.infrastructure.adapter.in.web.dto.HealthResponse;

import java.util.Map;
import java.util.stream.Collectors;

/**
 * Входной HTTP-адаптер: делегирует получение состояния в GetHealthUseCase.
 */
@RestController
public class HealthController {

    private final GetHealthUseCase getHealthUseCase;

    public HealthController(GetHealthUseCase getHealthUseCase) {
        this.getHealthUseCase = getHealthUseCase;
    }

    @GetMapping(value = "/health", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<HealthResponse> getHealth() {
        HealthReport report = getHealthUseCase.getHealth();
        Map<String, ComponentStatus> mappedComponents = report.components().entrySet().stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        entry -> new ComponentStatus(entry.getValue().status(), entry.getValue().details())
                ));
        HealthResponse response = new HealthResponse(
                report.status(),
                report.service(),
                report.version(),
                mappedComponents
        );
        return ResponseEntity.ok(response);
    }
}
