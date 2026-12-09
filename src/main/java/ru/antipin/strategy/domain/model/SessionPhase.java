package ru.antipin.strategy.domain.model;

/**
 * Фаза торговой сессии свечи (Глава 3 и Глава 7 документации платформы).
 */
public enum SessionPhase {
    OUTSIDE_MAIN_SESSION,
    MAIN_SESSION_WARMUP,
    MAIN_SESSION,
    FLATTEN,
    UNSPECIFIED;

    public static SessionPhase fromString(String raw) {
        if (raw == null || raw.isBlank()) {
            return UNSPECIFIED;
        }
        try {
            return SessionPhase.valueOf(raw.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            return UNSPECIFIED;
        }
    }

    public boolean allowsNewEntries() {
        return this == MAIN_SESSION || this == UNSPECIFIED;
    }
}
