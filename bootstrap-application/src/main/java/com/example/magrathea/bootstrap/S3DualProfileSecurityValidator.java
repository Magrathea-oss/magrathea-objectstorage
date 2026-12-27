package com.example.magrathea.bootstrap;

import com.example.magrathea.s3api.security.S3CredentialStore;
import com.example.magrathea.s3api.security.S3SecurityProperties;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Enforces dual-profile startup posture (ADR 0134):
 * <ul>
 *   <li>Rejects simultaneous activation of {@code production} and {@code developer} profiles.</li>
 *   <li>When {@code production} is active and {@code s3.security.fail-closed-validation=true},
 *       fails startup closed if S3 or enabled Admin security is disabled, if auto-bootstrap is
 *       enabled, if storage or key paths point into ephemeral {@code target/}/{@code /tmp}
 *       directories (unless {@code s3.security.allow-ephemeral-root=true}), if zero active S3
 *       credentials exist, or if external KMS settings are incomplete.</li>
 * </ul>
 */
@Configuration(proxyBeanMethods = false)
public class S3DualProfileSecurityValidator implements InitializingBean {

    private final Environment environment;
    private final ObjectProvider<S3SecurityProperties> securityPropertiesProvider;
    private final ObjectProvider<S3CredentialStore> credentialStoreProvider;
    private final boolean s3ApiEnabled;
    private final boolean adminApiEnabled;
    private final boolean adminSecurityEnabled;
    private final String storageRoot;

    public S3DualProfileSecurityValidator(
            Environment environment,
            ObjectProvider<S3SecurityProperties> securityPropertiesProvider,
            ObjectProvider<S3CredentialStore> credentialStoreProvider,
            @Value("${s3.api.enabled:true}") boolean s3ApiEnabled,
            @Value("${admin.api.enabled:true}") boolean adminApiEnabled,
            @Value("${admin.security.enabled:false}") boolean adminSecurityEnabled,
            @Value("${storage.engine.filesystem.root:}") String storageRoot) {
        this.environment = environment;
        this.securityPropertiesProvider = securityPropertiesProvider;
        this.credentialStoreProvider = credentialStoreProvider;
        this.s3ApiEnabled = s3ApiEnabled;
        this.adminApiEnabled = adminApiEnabled;
        this.adminSecurityEnabled = adminSecurityEnabled;
        this.storageRoot = storageRoot;
    }

    @Override
    public void afterPropertiesSet() {
        Set<String> activeProfiles = Arrays.stream(environment.getActiveProfiles())
            .map(p -> p.toLowerCase(Locale.ROOT))
            .collect(Collectors.toSet());

        if (activeProfiles.contains("production") && activeProfiles.contains("developer")) {
            throw new IllegalStateException(
                "Conflicting Spring profiles 'production' and 'developer' cannot both be active");
        }

        if (!activeProfiles.contains("production")) {
            return;
        }

        S3SecurityProperties props = securityPropertiesProvider.getIfAvailable();
        if (props == null || !props.isFailClosedValidation()) {
            return;
        }

        if (s3ApiEnabled && !props.isEnabled()) {
            throw new IllegalStateException(
                "Production profile fail-closed check failed: s3.security.enabled must be true");
        }
        if (props.isAutoBootstrap()) {
            throw new IllegalStateException(
                "Production profile fail-closed check failed: s3.security.auto-bootstrap must be false in production");
        }
        if (adminApiEnabled && !adminSecurityEnabled) {
            throw new IllegalStateException(
                "Production profile fail-closed check failed: admin.security.enabled must be true when admin.api.enabled=true");
        }
        if (!props.isAllowEphemeralRoot()) {
            if (storageRoot == null || storageRoot.isBlank()) {
                throw new IllegalStateException(
                    "Production profile fail-closed check failed: storage.engine.filesystem.root must be explicitly configured");
            }
            if (isEphemeralPath(storageRoot)) {
                throw new IllegalStateException(
                    "Production profile fail-closed check failed: storage.engine.filesystem.root points to an ephemeral path: "
                        + storageRoot);
            }
        }

        if (s3ApiEnabled && props.isEnabled()) {
            String provider = props.getKms().getProvider().trim().toLowerCase(Locale.ROOT);
            if ("local".equals(provider)) {
                if (props.getKeyFile() == null || props.getKeyFile().isBlank()) {
                    throw new IllegalStateException(
                        "Production profile fail-closed check failed: s3.security.key-file must be explicitly configured for local KMS");
                }
                if (!props.isAllowEphemeralRoot() && isEphemeralPath(props.getKeyFile())) {
                    throw new IllegalStateException(
                        "Production profile fail-closed check failed: s3.security.key-file points to an ephemeral path: "
                            + props.getKeyFile());
                }
            } else if ("vault-transit".equals(provider)) {
                if (isBlank(props.getKms().getUri())
                        || isBlank(props.getKms().getToken())
                        || isBlank(props.getKms().getKeyName())) {
                    throw new IllegalStateException(
                        "Production profile fail-closed check failed: s3.security.kms.{uri,token,key-name} are required for vault-transit KMS");
                }
            } else {
                throw new IllegalStateException(
                    "Production profile fail-closed check failed: unknown s3.security.kms.provider '" + provider + "'");
            }

            S3CredentialStore store = credentialStoreProvider.getIfAvailable();
            long activeCount = store == null ? 0L : store.loadCredentials().stream()
                .filter(c -> !c.revoked())
                .count();
            if (activeCount == 0L) {
                throw new IllegalStateException(
                    "Production profile fail-closed check failed: at least one active S3 credential must be configured");
            }
        }
    }

    private static boolean isEphemeralPath(String rawPath) {
        String normalized = Path.of(rawPath).normalize().toString();
        if (normalized.equals("target") || normalized.startsWith("target/")
                || normalized.contains("/target/") || normalized.startsWith("/tmp/")) {
            return true;
        }
        String sysTmp = System.getProperty("java.io.tmpdir");
        if (sysTmp != null && !sysTmp.isBlank()) {
            String normTmp = Path.of(sysTmp).toAbsolutePath().normalize().toString();
            String absPath = Path.of(rawPath).toAbsolutePath().normalize().toString();
            if (absPath.equals(normTmp) || absPath.startsWith(normTmp + "/")) {
                return true;
            }
        }
        return false;
    }

    private static boolean isBlank(String v) {
        return v == null || v.isBlank();
    }
}
