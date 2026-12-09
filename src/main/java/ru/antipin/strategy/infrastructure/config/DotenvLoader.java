package ru.antipin.strategy.infrastructure.config;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Загружает переменные из локального файла {@code .env} в системные свойства JVM, если файл существует.
 * Реальные переменные окружения и уже заданные свойства имеют приоритет и не перезаписываются.
 */
public final class DotenvLoader {

    private DotenvLoader() {
    }

    public static void loadIfPresent() {
        loadIfPresent(Path.of(".env"));
    }

    static void loadIfPresent(Path envPath) {
        if (!Files.exists(envPath)) {
            return;
        }
        try (BufferedReader reader = Files.newBufferedReader(envPath, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                applyLine(line.trim());
            }
        } catch (IOException ignored) {
            // Файл .env опционален: при ошибке чтения сервис использует обычные переменные окружения
        }
    }

    private static void applyLine(String line) {
        if (line.isEmpty() || line.startsWith("#")) {
            return;
        }
        int eqIndex = line.indexOf('=');
        if (eqIndex <= 0) {
            return;
        }
        String key = line.substring(0, eqIndex).trim();
        String value = unquote(line.substring(eqIndex + 1).trim());
        if (System.getProperty(key) == null && System.getenv(key) == null) {
            System.setProperty(key, value);
        }
    }

    private static String unquote(String value) {
        boolean doubleQuoted = value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"");
        boolean singleQuoted = value.length() >= 2 && value.startsWith("'") && value.endsWith("'");
        return (doubleQuoted || singleQuoted) ? value.substring(1, value.length() - 1) : value;
    }
}
