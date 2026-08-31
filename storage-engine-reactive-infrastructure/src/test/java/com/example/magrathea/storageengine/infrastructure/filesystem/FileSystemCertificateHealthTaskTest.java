package com.example.magrathea.storageengine.infrastructure.filesystem;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FileSystemCertificateHealthTaskTest {

    private static final Clock CLOCK = Clock.fixed(
            Instant.parse("2026-09-01T00:00:00Z"), ZoneOffset.UTC);

    @TempDir
    Path root;

    @Test
    void maximumIntegerRecordOfferCannotOverflowCanonicalPageEnd() {
        FileSystemCertificateHealthTask task = new FileSystemCertificateHealthTask(
                List.of(
                        binding("role-a", root.resolve("missing-a.pem")),
                        binding("role-b", root.resolve("missing-b.pem"))),
                root.resolve("runtime"), Duration.ZERO, CLOCK);

        var page = task.runPage(new FileSystemCertificateHealthTask.CertificateHealthBudget(
                Integer.MAX_VALUE, 1, Instant.now().plusSeconds(5), () -> false)).block();

        assertThat(page).isNotNull();
        assertThat(page.catalogEntriesRead()).isEqualTo(2);
        assertThat(page.scanned()).isEqualTo(2);
        assertThat(page.failed()).isEqualTo(2);
        assertThat(page.incomplete()).isFalse();
    }

    @Test
    void malformedCursorSafelyRestartsOneFiniteReadOnlyPage() throws Exception {
        Path runtime = root.resolve("runtime");
        Path cursor = runtime.resolve("system-health/certificate-health.cursor");
        Files.createDirectories(cursor.getParent());
        Files.writeString(cursor, "not-a-cursor\n");
        FileSystemCertificateHealthTask task = new FileSystemCertificateHealthTask(
                List.of(binding("role-a", root.resolve("missing.pem"))),
                runtime, Duration.ofDays(14), CLOCK);

        var page = task.runPage(new FileSystemCertificateHealthTask.CertificateHealthBudget(
                1, 1, Instant.now().plusSeconds(5), () -> false)).block();

        assertThat(page).isNotNull();
        assertThat(page.cursorInvalidated()).isTrue();
        assertThat(page.scanned()).isEqualTo(1);
        assertThat(page.failed()).isEqualTo(1);
        assertThat(page.incomplete()).isFalse();
        assertThat(Files.exists(cursor)).isFalse();
    }

    @Test
    void duplicateStableRolesAreRejectedBeforeAnyCursorOrFileRead() {
        assertThatThrownBy(() -> new FileSystemCertificateHealthTask(
                List.of(
                        binding("duplicate-role", root.resolve("first.pem")),
                        binding("duplicate-role", root.resolve("second.pem"))),
                root.resolve("runtime"), Duration.ZERO, CLOCK))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate certificate-health stable identity");

        assertThat(Files.exists(root.resolve("runtime"))).isFalse();
    }

    private static FileSystemCertificateHealthTask.CertificateBinding binding(
            String id, Path path) {
        return new FileSystemCertificateHealthTask.CertificateBinding(id, path);
    }
}
