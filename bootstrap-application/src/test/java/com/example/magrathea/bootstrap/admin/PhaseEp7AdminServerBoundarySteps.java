package com.example.magrathea.bootstrap.admin;

import com.example.magrathea.admin.AdminApiApplication;
import com.example.magrathea.bootstrap.AdminServerConfig;
import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.testfixture.admin.AdminJwtTestConfiguration;
import com.jayway.jsonpath.JsonPath;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.RouterFunction;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class PhaseEp7AdminServerBoundarySteps {

    private ConfigurableApplicationContext context;
    private boolean s3Enabled;
    private boolean adminEnabled;
    private boolean adminSecurityEnabled;
    private boolean standaloneAdmin;
    private boolean localS3KeyManagement;
    private int configuredS3Port;
    private int configuredAdminPort;
    private int s3Port;
    private int adminPort;
    private EntityExchangeResult<byte[]> response;
    private boolean includeTestJwtDecoder = true;
    private Throwable startupFailure;

    @After
    public void stopApplication() {
        if (context != null) {
            context.close();
            context = null;
        }
    }

    @Given("bootstrap configuration enables the S3 Data Plane and disables the Admin Control Plane")
    public void enableS3AndDisableAdmin() {
        s3Enabled = true;
        adminEnabled = false;
        adminSecurityEnabled = false;
        configuredS3Port = 0;
        configuredAdminPort = unusedPort();
    }

    @Given("bootstrap configuration disables the S3 Data Plane and enables the Admin Control Plane")
    public void disableS3AndEnableAdmin() {
        s3Enabled = false;
        adminEnabled = true;
        adminSecurityEnabled = false;
        configuredS3Port = unusedPort();
        configuredAdminPort = 0;
    }

    @Given("bootstrap configuration disables the S3 Data Plane and the Admin Control Plane")
    public void disableBothBoundaries() {
        s3Enabled = false;
        adminEnabled = false;
        adminSecurityEnabled = false;
        configuredS3Port = unusedPort();
        configuredAdminPort = unusedPort();
    }

    @Given("bootstrap configuration enables the S3 Data Plane and the Admin Control Plane on different ephemeral ports")
    public void enableBothBoundaries() {
        s3Enabled = true;
        adminEnabled = true;
        adminSecurityEnabled = false;
        configuredS3Port = 0;
        configuredAdminPort = 0;
    }

    @Given("the Admin Control Plane is enabled with Spring Security Reactive JWT authentication")
    public void enableSecuredAdminBoundary() {
        s3Enabled = true;
        adminEnabled = true;
        adminSecurityEnabled = true;
        configuredS3Port = 0;
        configuredAdminPort = 0;
    }

    @Given("the Admin Control Plane is enabled with Spring Security Reactive JWT authentication and local S3 key management")
    public void enableSecuredAdminWithLocalS3KeyManagement() {
        enableSecuredAdminBoundary();
        localS3KeyManagement = true;
    }

    @Given("the standalone Admin application is enabled with Spring Security Reactive JWT authentication")
    public void enableSecuredStandaloneAdmin() {
        standaloneAdmin = true;
        s3Enabled = false;
        adminEnabled = true;
        adminSecurityEnabled = true;
        configuredS3Port = unusedPort();
        configuredAdminPort = 0;
    }

    @Given("the Admin Control Plane is enabled with JWT authentication but no issuer, JWK set, or ReactiveJwtDecoder")
    public void enableSecuredAdminWithoutDecoder() {
        s3Enabled = true;
        adminEnabled = true;
        adminSecurityEnabled = true;
        includeTestJwtDecoder = false;
        configuredS3Port = 0;
        configuredAdminPort = unusedPort();
    }

    @Given("JWT principal {string} has scope {string}")
    @Given("JWT principal {string} has scopes {string}")
    public void jwtPrincipalHasScopes(String principal, String scopes) {
        if ("ops-reader".equals(principal)) {
            assertThat(scopes).isEqualTo("magrathea.admin.read");
        } else if ("ops-operator".equals(principal)) {
            assertThat(scopes).isEqualTo("magrathea.admin.read magrathea.admin.write");
        } else {
            throw new AssertionError("Unsupported Admin JWT fixture principal: " + principal);
        }
    }

    @When("the application starts with an ephemeral S3 port")
    public void startWithEphemeralS3Port() {
        startApplication();
    }

    @When("the application starts with Admin security disabled for the trusted test boundary")
    public void startTrustedAdminBoundary() {
        assertThat(adminSecurityEnabled).isFalse();
        startApplication();
    }

    @When("the application starts with secured S3 key-management status")
    public void startWithSecuredS3KeyManagementStatus() {
        assertThat(localS3KeyManagement).isTrue();
        startApplication();
    }

    @When("the application starts with reserved S3 and Admin ports")
    public void startWithReservedPorts() {
        assertThat(configuredS3Port).isPositive();
        assertThat(configuredAdminPort).isPositive();
        startApplication();
    }

    @When("the standalone application starts with an ephemeral Admin port and a reserved S3 port")
    public void startStandaloneAdmin() {
        assertThat(standaloneAdmin).isTrue();
        assertThat(configuredS3Port).isPositive();
        startApplication();
    }

    @When("application startup is attempted")
    public void applicationStartupIsAttempted() {
        try {
            startApplication();
        } catch (Throwable failure) {
            startupFailure = failure;
        }
    }

    @When("an anonymous client requests GET {string} on the Admin port")
    public void anonymousAdminGet(String path) {
        ensureStarted();
        response = adminClient().get().uri(path).exchange().expectBody().returnResult();
    }

    @When("an anonymous client requests GET {string} on the S3 port")
    public void anonymousS3Get(String path) {
        ensureStarted();
        response = s3Client().get().uri(path).exchange().expectBody().returnResult();
    }

    @When("principal {string} requests GET {string} on the Admin port")
    public void principalAdminGet(String principal, String path) {
        ensureStarted();
        response = adminClient().get().uri(path)
            .header(HttpHeaders.AUTHORIZATION, bearer(principal))
            .exchange().expectBody().returnResult();
    }

    @When("principal {string} requests PUT {string} with quota bytes {long} on the Admin port")
    public void principalAdminPutQuota(String principal, String path, long quotaBytes) {
        ensureStarted();
        response = adminClient().put().uri(path)
            .header(HttpHeaders.AUTHORIZATION, bearer(principal))
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of("quotaBytes", quotaBytes))
            .exchange().expectBody().returnResult();
    }

    @When("principal {string} repeats the quota request on the Admin port")
    public void principalRepeatsQuotaRequest(String principal) {
        principalAdminPutQuota(principal, "/admin/buckets/enterprise-archive/quota", 21_474_836_480L);
    }

    @When("principal {string} requests POST {string} on the Admin port")
    public void principalAdminPost(String principal, String path) {
        ensureStarted();
        response = adminClient().post().uri(path)
            .header(HttpHeaders.AUTHORIZATION, bearer(principal))
            .exchange().expectBody().returnResult();
    }

    @Then("startup fails before the Admin listener binds")
    public void startupFailsBeforeAdminBinds() {
        assertThat(startupFailure).isNotNull();
        assertThat(context).isNull();
        assertThatThrownBy(() -> {
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress("127.0.0.1", configuredAdminPort), 250);
            }
        }).isInstanceOf(IOException.class);
    }

    @Then("the failure identifies the missing ReactiveJwtDecoder dependency")
    public void failureIdentifiesMissingDecoder() {
        assertThat(causalMessages(startupFailure)).contains("ReactiveJwtDecoder");
    }

    @Then("secured mode is not downgraded to trusted mode")
    public void securedModeDoesNotDowngrade() {
        assertThat(adminSecurityEnabled).isTrue();
        assertThat(startupFailure).isNotNull();
        assertThat(context).isNull();
    }

    @Then("the reserved Admin port refuses TCP connections")
    public void reservedAdminPortRefusesConnections() {
        assertThat(context.getBeansOfType(AdminServerConfig.AdminNettyWebServer.class)).isEmpty();
        assertPortRefusesConnections(configuredAdminPort);
    }

    @Then("the reserved S3 port refuses TCP connections")
    public void reservedS3PortRefusesConnections() {
        assertThat(context.containsBean("s3Routes")).isFalse();
        if (!standaloneAdmin) {
            assertThat(context).isNotInstanceOf(WebServerApplicationContext.class);
            assertThat(context.getBeansOfType(RouterFunction.class)).isEmpty();
        }
        assertPortRefusesConnections(configuredS3Port);
    }

    @Then("an S3 ListBuckets request on the S3 port returns status {int} with content type {string}")
    public void listBucketsOnS3Port(int status, String contentType) {
        s3Client().get().uri("/")
            .accept(MediaType.APPLICATION_XML)
            .exchange()
            .expectStatus().isEqualTo(status)
            .expectHeader().contentType(MediaType.parseMediaType(contentType))
            .expectBody().returnResult();
    }

    @Then("startup completes without a boundary initialization failure")
    public void startupCompletesWithoutBoundaryFailure() {
        assertThat(startupFailure).isNull();
        assertThat(context).isNotNull();
        assertThat(context.isRunning()).isTrue();
    }

    @Then("GET {string} on the S3 port returns status {int}")
    public void getOnS3Port(String path, int status) {
        s3Client().get().uri(path).exchange()
            .expectStatus().isEqualTo(status)
            .expectBody().returnResult();
    }

    @Then("GET {string} on the S3 port returns status {int} without HTML content")
    public void getOnS3PortWithoutHtml(String path, int status) {
        EntityExchangeResult<byte[]> result = s3Client().get().uri(path)
            .accept(MediaType.TEXT_HTML)
            .exchange()
            .expectStatus().isEqualTo(status)
            .expectBody().returnResult();
        MediaType contentType = result.getResponseHeaders().getContentType();
        assertThat(contentType == null || !contentType.isCompatibleWith(MediaType.TEXT_HTML))
            .as("S3 listener must not publish the Admin HTML asset")
            .isTrue();
    }

    @Then("GET {string} on the Admin port returns status {int} with content type {string}")
    public void getOnAdminPort(String path, int status, String contentType) {
        adminClient().get().uri(path)
            .exchange()
            .expectStatus().isEqualTo(status)
            .expectHeader().contentType(MediaType.parseMediaType(contentType))
            .expectBody().returnResult();
        assertThat(adminPort).isNotEqualTo(s3Port);
    }

    @Then("the Admin-only bootstrap keeps the process alive until lifecycle shutdown")
    public void adminOnlyBootstrapKeepsProcessAlive() {
        assertThat(context.isRunning()).isTrue();
        assertThat(context.getEnvironment().getProperty("spring.main.keep-alive", Boolean.class))
            .isTrue();
        assertThat(context.getBean(AdminServerConfig.AdminNettyWebServer.class).isRunning()).isTrue();
    }

    @Then("PUT {string} on the Admin port returns status {int}")
    public void putOnAdminPort(String path, int status) {
        adminClient().put().uri(path).exchange()
            .expectStatus().isEqualTo(status)
            .expectBody().returnResult();
    }

    @Then("the Admin response status is {int} and its WWW-Authenticate header identifies bearer authentication")
    public void adminAuthenticationFailure(int status) {
        assertThat(response.getStatus().value()).isEqualTo(status);
        assertThat(response.getResponseHeaders().getFirst(HttpHeaders.WWW_AUTHENTICATE))
            .startsWith("Bearer");
    }

    @Then("the Admin response status is {int}")
    public void adminResponseStatus(int status) {
        assertThat(response.getStatus().value()).isEqualTo(status);
    }

    @Then("the S3 response status is {int} without a WWW-Authenticate header")
    public void s3ResponseStatusWithoutAuthenticationChallenge(int status) {
        assertThat(response.getStatus().value()).isEqualTo(status);
        assertThat(response.getResponseHeaders().getFirst(HttpHeaders.WWW_AUTHENTICATE)).isNull();
    }

    @Then("the Admin response status is {int} with key rotation generation {long} and one decrypt-capable key")
    public void adminKeyStatusWithOneKey(int status, long generation) {
        assertKeyStatus(status, generation, 1);
    }

    @Then("the Admin response status is {int} with key rotation generation {long} and two decrypt-capable keys")
    public void adminKeyStatusWithTwoKeys(int status, long generation) {
        assertKeyStatus(status, generation, 2);
    }

    @Then("no Admin key status or rotation response is exposed on the S3 listener")
    public void noKeyManagementResponseOnS3Listener() {
        EntityExchangeResult<byte[]> status = s3Client().get().uri("/admin/security/s3-keys")
            .exchange().expectBody().returnResult();
        EntityExchangeResult<byte[]> rotation = s3Client().post()
            .uri("/admin/security/s3-keys/rotate")
            .exchange().expectBody().returnResult();
        for (EntityExchangeResult<byte[]> result : java.util.List.of(status, rotation)) {
            String body = new String(result.getResponseBody(), StandardCharsets.UTF_8);
            assertThat(result.getStatus().is2xxSuccessful()).isFalse();
            assertThat(body).doesNotContain("currentKeyId", "rotationGeneration", "decryptKeyCount");
        }
    }

    @Then("the Admin response status is {int} and quota bytes are {long}")
    public void adminResponseStatusAndQuota(int status, long quotaBytes) {
        assertThat(response.getStatus().value()).isEqualTo(status);
        String body = new String(response.getResponseBody(), StandardCharsets.UTF_8);
        Number actual = JsonPath.read(body, "$.quotaBytes");
        assertThat(actual.longValue()).isEqualTo(quotaBytes);
    }

    private void startApplication() {
        assertThat(context).isNull();
        String storageRoot = "target/ep7-admin-server-boundary/" + UUID.randomUUID();
        Class<?> applicationSource = standaloneAdmin
            ? AdminApiApplication.class : MagratheaApplication.class;
        Class<?>[] sources = includeTestJwtDecoder
            ? new Class<?>[] {applicationSource, AdminJwtTestConfiguration.class}
            : new Class<?>[] {applicationSource};
        SpringApplication application = standaloneAdmin
            ? new SpringApplicationBuilder(sources)
                .web(WebApplicationType.REACTIVE)
                .properties("admin.api.standalone=true")
                .build()
            : MagratheaApplication.createApplication(sources);
        context = application.run(
                "--server.port=" + (standaloneAdmin ? configuredAdminPort : configuredS3Port),
                "--s3.api.enabled=" + s3Enabled,
                "--s3.security.enabled=" + localS3KeyManagement,
                "--s3.security.key-file=" + storageRoot + "/security/s3-keyring.key",
                "--admin.api.enabled=" + adminEnabled,
                "--admin.server.port=" + configuredAdminPort,
                "--admin.security.enabled=" + adminSecurityEnabled,
                "--storage.engine.filesystem.root=" + storageRoot,
                "--storage.engine.filesystem.node-count=1",
                "--spring.main.banner-mode=off",
                "--logging.level.root=ERROR");
        if (standaloneAdmin) {
            assertThat(context).isInstanceOf(WebServerApplicationContext.class);
            adminPort = ((WebServerApplicationContext) context).getWebServer().getPort();
            s3Port = configuredS3Port;
            assertThat(context.getBeansOfType(AdminServerConfig.AdminNettyWebServer.class)).isEmpty();
            return;
        }
        if (s3Enabled) {
            assertThat(context).isInstanceOf(WebServerApplicationContext.class);
            s3Port = ((WebServerApplicationContext) context).getWebServer().getPort();
        } else {
            assertThat(context).isNotInstanceOf(WebServerApplicationContext.class);
            s3Port = configuredS3Port;
        }
        if (adminEnabled) {
            AdminServerConfig.AdminNettyWebServer admin =
                context.getBean(AdminServerConfig.AdminNettyWebServer.class);
            adminPort = admin.getPort();
            assertThat(adminPort).isPositive();
        }
    }

    private void assertKeyStatus(int status, long generation, int decryptKeyCount) {
        assertThat(response.getStatus().value()).isEqualTo(status);
        String body = new String(response.getResponseBody(), StandardCharsets.UTF_8);
        assertThat(((Number) JsonPath.read(body, "$.rotationGeneration")).longValue())
            .isEqualTo(generation);
        assertThat(((Number) JsonPath.read(body, "$.decryptKeyCount")).intValue())
            .isEqualTo(decryptKeyCount);
        assertThat((String) JsonPath.read(body, "$.currentKeyId")).matches("[0-9a-f]{32}");
    }

    private void ensureStarted() {
        if (context == null) {
            startApplication();
        }
    }

    private WebTestClient s3Client() {
        return WebTestClient.bindToServer()
            .baseUrl("http://127.0.0.1:" + s3Port)
            .build();
    }

    private WebTestClient adminClient() {
        return WebTestClient.bindToServer()
            .baseUrl("http://127.0.0.1:" + adminPort)
            .build();
    }

    private static String bearer(String principal) {
        return "Bearer " + switch (principal) {
            case "ops-reader" -> AdminJwtTestConfiguration.READER_TOKEN;
            case "ops-operator" -> AdminJwtTestConfiguration.OPERATOR_TOKEN;
            default -> throw new AssertionError("Unsupported Admin JWT fixture principal: " + principal);
        };
    }

    private static String causalMessages(Throwable failure) {
        StringBuilder messages = new StringBuilder();
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (current.getMessage() != null) {
                messages.append(current.getMessage()).append('\n');
            }
        }
        return messages.toString();
    }

    private static void assertPortRefusesConnections(int port) {
        assertThatThrownBy(() -> {
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress("127.0.0.1", port), 250);
            }
        }).isInstanceOf(IOException.class);
    }

    private static int unusedPort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException error) {
            throw new IllegalStateException("Unable to reserve a disabled-boundary test port", error);
        }
    }

}
