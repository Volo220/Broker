package com.volo.broker.persistence.aol.io;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class AolIoPackagePurityTest {

    private static final Path IO_PACKAGE_DIR = Path.of("src/main/java/com/volo/broker/persistence/aol/io");

    @Test
    @DisplayName("aol.io package imports only java.* or com.volo.broker.persistence.aol.io.*")
    void aol_io_has_no_external_or_codec_imports() throws IOException {
        List<Path> sourceFiles;
        try (Stream<Path> stream = Files.list(IO_PACKAGE_DIR)) {
            sourceFiles = stream
                    .filter(p -> p.toString().endsWith(".java"))
                    .sorted()
                    .toList();
        }

        assertThat(sourceFiles).hasSizeGreaterThanOrEqualTo(5);

        for (Path file : sourceFiles) {
            List<String> lines = Files.readAllLines(file);
            for (String line : lines) {
                String trimmed = line.trim();
                if (!trimmed.startsWith("import ")) {
                    continue;
                }
                String target = trimmed
                        .replaceFirst("^import\\s+(?:static\\s+)?", "")
                        .replaceFirst(";$", "")
                        .trim();
                assertThat(target)
                        .as("Forbidden import '%s' in %s", target, file.getFileName())
                        .satisfiesAnyOf(
                                imp -> assertThat(imp).startsWith("java."),
                                imp -> assertThat(imp).startsWith("com.volo.broker.persistence.aol.io.")
                        );
            }
        }
    }
}
