package ru.antipin.strategy.infrastructure.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class DotenvLoaderTest {

    @TempDir
    Path tempDir;

    @Test
    void shouldLoadKeysSkipCommentsAndStripQuotes() throws Exception {
        Path env = tempDir.resolve(".env");
        Files.writeString(env, """
                # комментарий
                DOTENV_TEST_PLAIN=value1
                DOTENV_TEST_QUOTED="Антипин Александр"
                DOTENV_TEST_SINGLE='single value'

                BROKEN_LINE_WITHOUT_EQUALS
                """);

        try {
            DotenvLoader.loadIfPresent(env);

            assertEquals("value1", System.getProperty("DOTENV_TEST_PLAIN"));
            assertEquals("Антипин Александр", System.getProperty("DOTENV_TEST_QUOTED"));
            assertEquals("single value", System.getProperty("DOTENV_TEST_SINGLE"));
            assertNull(System.getProperty("BROKEN_LINE_WITHOUT_EQUALS"));
        } finally {
            System.clearProperty("DOTENV_TEST_PLAIN");
            System.clearProperty("DOTENV_TEST_QUOTED");
            System.clearProperty("DOTENV_TEST_SINGLE");
        }
    }

    @Test
    void shouldNotOverrideAlreadyDefinedProperty() throws Exception {
        Path env = tempDir.resolve(".env");
        Files.writeString(env, "DOTENV_TEST_KEEP=from-file\n");
        System.setProperty("DOTENV_TEST_KEEP", "from-jvm");

        try {
            DotenvLoader.loadIfPresent(env);
            assertEquals("from-jvm", System.getProperty("DOTENV_TEST_KEEP"));
        } finally {
            System.clearProperty("DOTENV_TEST_KEEP");
        }
    }

    @Test
    void shouldIgnoreMissingFile() {
        DotenvLoader.loadIfPresent(tempDir.resolve("absent.env"));
    }
}
