package com.example.magrathea.bootstrap;

import com.example.magrathea.admin.application.port.AdminBackendStatusProvider;
import com.example.magrathea.admin.application.port.AdminMultipartExpiryPolicyProvider;
import com.example.magrathea.admin.application.port.AdminOperationalReportProvider;
import com.example.magrathea.admin.application.port.AdminReadinessContributor;
import com.example.magrathea.admin.application.port.AdminS3AccessControlProvider;
import com.example.magrathea.admin.application.port.AdminS3KeyManagementProvider;
import com.example.magrathea.admin.web.AdminRouter;
import com.example.magrathea.s3api.security.S3CredentialStore;
import com.example.magrathea.s3api.security.S3SecurityAuthorizer;
import com.example.magrathea.s3api.security.S3SecurityProperties;
import com.example.magrathea.storageengine.application.port.BucketCapacityPort;
import com.example.magrathea.storageengine.application.port.DiskSetCatalog;
import com.example.magrathea.storageengine.application.port.StorageDeviceCatalog;
import com.example.magrathea.storageengine.application.port.StoragePolicyCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.net.URI;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class LocalS3AccessControlAdminAdapterTest {

    @Test
    void createsUpdatesAndRevokesScopedAccessKeysWithLiveAuthorization(@TempDir Path tempDir) {
        S3SecurityProperties props = new S3SecurityProperties();
        props.setEnabled(true);
        props.setCredentialFile(tempDir.resolve("s3-credentials.properties").toString());
        props.setPolicyFile(tempDir.resolve("s3-policy.properties").toString());

        S3CredentialStore credentialStore = new S3CredentialStore(props);
        S3SecurityAuthorizer authorizer = new S3SecurityAuthorizer(props);
        LocalS3AccessControlAdminAdapter adapter =
            new LocalS3AccessControlAdminAdapter(credentialStore, authorizer);

        WebTestClient client = clientWithAccessControl(adapter);

        AtomicReference<String> createdKey = new AtomicReference<>();
        AtomicReference<String> createdSecret = new AtomicReference<>();

        client.post().uri("/admin/security/access-keys")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue("""
                {
                  "principal": "photos-sync",
                  "grants": [
                    { "bucket": "family-media", "permission": "READ_ONLY", "keyPrefix": "2026/" }
                  ]
                }
                """)
            .exchange()
            .expectStatus().isCreated()
            .expectBody()
            .jsonPath("$.accessKey").value(v -> {
                assertThat(v.toString()).startsWith("AKIA");
                createdKey.set(v.toString());
            })
            .jsonPath("$.secretKey").value(v -> {
                assertThat(v.toString()).hasSize(40);
                createdSecret.set(v.toString());
            })
            .jsonPath("$.principal").isEqualTo("photos-sync");

        // Subsequent GET inventory never exposes secretKey
        client.get().uri("/admin/security/access-keys")
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.durableMutationSupported").isEqualTo(true)
            .jsonPath("$.count").isEqualTo(1)
            .jsonPath("$.accessKeys[0].accessKey").isEqualTo(createdKey.get())
            .jsonPath("$.accessKeys[0].mutable").isEqualTo(true)
            .jsonPath("$.accessKeys[0].secretKey").doesNotExist();

        // Verify live S3 authorizer enforces READ_ONLY grant on family-media/2026/*
        assertThat(authorizer.authorize(
            "photos-sync",
            MockServerHttpRequest.method(HttpMethod.GET, URI.create("http://localhost:8080/family-media/2026/a.jpg")).build()
        ).allowed()).isTrue();
        assertThat(authorizer.authorize(
            "photos-sync",
            MockServerHttpRequest.method(HttpMethod.PUT, URI.create("http://localhost:8080/family-media/2026/a.jpg")).build()
        ).allowed()).isFalse();
        assertThat(authorizer.authorize(
            "photos-sync",
            MockServerHttpRequest.method(HttpMethod.GET, URI.create("http://localhost:8080/other-bucket/2026/a.jpg")).build()
        ).allowed()).isFalse();

        // Elevate grant to READ_WRITE via PUT /admin/security/access-keys/{accessKey}/grants
        client.put().uri("/admin/security/access-keys/{key}/grants", createdKey.get())
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue("""
                {
                  "grants": [
                    { "bucket": "family-media", "permission": "READ_WRITE", "keyPrefix": "" }
                  ]
                }
                """)
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.accessKey").isEqualTo(createdKey.get())
            .jsonPath("$.revoked").isEqualTo(false);

        assertThat(authorizer.authorize(
            "photos-sync",
            MockServerHttpRequest.method(HttpMethod.PUT, URI.create("http://localhost:8080/family-media/2026/a.jpg")).build()
        ).allowed()).isTrue();

        // Revoke key via DELETE /admin/security/access-keys/{accessKey}
        client.delete().uri("/admin/security/access-keys/{key}", createdKey.get())
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.accessKey").isEqualTo(createdKey.get())
            .jsonPath("$.revoked").isEqualTo(true);

        assertThat(credentialStore.findByAccessKey(createdKey.get())).isEmpty();
    }

    @Test
    void createsHumanUsersAuthenticatesConsoleSessionAndResetsPasswords(@TempDir Path tempDir) throws Exception {
        S3SecurityProperties props = new S3SecurityProperties();
        props.setEnabled(true);
        props.setAutoBootstrap(true);
        props.setCredentialFile(tempDir.resolve("s3-credentials.tsv").toString());
        props.setPolicyFile(tempDir.resolve("s3-policies.tsv").toString());
        Path receiptFile = tempDir.resolve("homelab-root-credentials.properties");
        props.setBootstrapReceiptFile(receiptFile.toString());

        S3CredentialStore credentialStore = new S3CredentialStore(props);
        credentialStore.upsertCredential(
            "AKIAHOMELABROOT", "Homelab-Secret-Root-Key-2026", "homelab-admin",
            "arn:aws:iam::000000000000:root", "000000000000", false);
        java.nio.file.Files.writeString(
            receiptFile,
            "principal=homelab-admin\naccessKey=AKIAHOMELABROOT\nsecretKey=Homelab-Secret-Root-Key-2026\n");

        S3SecurityAuthorizer authorizer = new S3SecurityAuthorizer(props);
        LocalS3AccessControlAdminAdapter adapter =
            new LocalS3AccessControlAdminAdapter(credentialStore, authorizer, true);
        WebTestClient client = clientWithAccessControl(adapter);

        // Quick-Connect available in developer mode
        client.get().uri("/admin/security/users")
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.quickConnectAvailable").isEqualTo(true)
            .jsonPath("$.quickConnectPrincipal").isEqualTo("homelab-admin");

        client.post().uri("/admin/security/session")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue("{\"quickConnect\":true}")
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.authenticated").isEqualTo(true)
            .jsonPath("$.principal").isEqualTo("homelab-admin")
            .jsonPath("$.accessKey").isEqualTo("AKIAHOMELABROOT");

        // Create human user "mario" with password and bucket grant
        client.post().uri("/admin/security/users")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue("""
                {
                  "username": "mario",
                  "password": "Mario-Strong-Password-26!",
                  "grants": [
                    { "bucket": "studio-files", "permission": "READ_WRITE", "keyPrefix": "" }
                  ]
                }
                """)
            .exchange()
            .expectStatus().isCreated()
            .expectBody()
            .jsonPath("$.username").isEqualTo("mario")
            .jsonPath("$.password").doesNotExist();

        // Authenticate human user "mario" via POST /admin/security/session
        client.post().uri("/admin/security/session")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue("{\"username\":\"mario\",\"password\":\"Mario-Strong-Password-26!\"}")
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.authenticated").isEqualTo(true)
            .jsonPath("$.accountType").isEqualTo("HUMAN")
            .jsonPath("$.principal").isEqualTo("mario")
            .jsonPath("$.accessKey").isEqualTo("mario");

        // Wrong password returns 401
        client.post().uri("/admin/security/session")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue("{\"username\":\"mario\",\"password\":\"Wrong-Pass-999\"}")
            .exchange()
            .expectStatus().isEqualTo(401);

        // Reset password and verify new password succeeds
        client.put().uri("/admin/security/users/mario/password")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue("{\"password\":\"Mario-New-Password-2027!\"}")
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.username").isEqualTo("mario");

        client.post().uri("/admin/security/session")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue("{\"username\":\"mario\",\"password\":\"Mario-New-Password-2027!\"}")
            .exchange()
            .expectStatus().isOk();

        // Revoke user and verify login is blocked
        client.delete().uri("/admin/security/users/mario")
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.revoked").isEqualTo(true);

        client.post().uri("/admin/security/session")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue("{\"username\":\"mario\",\"password\":\"Mario-New-Password-2027!\"}")
            .exchange()
            .expectStatus().isEqualTo(401);
    }

    @Test
    void failsClosedWhenAccessControlProviderIsAbsent() {
        WebTestClient client = clientWithAccessControl(null);

        client.get().uri("/admin/security/access-keys")
            .exchange()
            .expectStatus().isEqualTo(503)
            .expectBody()
            .jsonPath("$.error.code").isEqualTo("s3-access-control-provider-not-configured");
    }

    private static WebTestClient clientWithAccessControl(AdminS3AccessControlProvider accessControlProvider) {
        AdminRouter router = new AdminRouter(
            provider(StoragePolicyCatalog.class, null),
            provider(StorageDeviceCatalog.class, null),
            provider(DiskSetCatalog.class, null),
            provider(BucketCapacityPort.class, null),
            provider(AdminBackendStatusProvider.class, null),
            provider(AdminOperationalReportProvider.class, null),
            provider(AdminS3KeyManagementProvider.class, null),
            provider(AdminReadinessContributor.class, null),
            provider(AdminMultipartExpiryPolicyProvider.class, null),
            provider(AdminS3AccessControlProvider.class, accessControlProvider));
        return WebTestClient.bindToRouterFunction(router.adminRoutes()).build();
    }

    private static <T> ObjectProvider<T> provider(Class<T> type, T bean) {
        StaticListableBeanFactory beanFactory = new StaticListableBeanFactory();
        if (bean != null) {
            beanFactory.addBean(type.getName(), bean);
        }
        return beanFactory.getBeanProvider(type);
    }
}
