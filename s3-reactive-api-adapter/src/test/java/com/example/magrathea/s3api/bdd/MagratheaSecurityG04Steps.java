package com.example.magrathea.s3api.bdd;

import com.example.magrathea.admin.config.AdminSecurityConfig;
import com.example.magrathea.admin.config.AdminSecurityIdentityBridge;
import com.example.magrathea.s3api.security.LocalS3KeyManagementService;
import com.example.magrathea.s3api.security.ObjectStoreApplicationAuthorizer;
import com.example.magrathea.s3api.security.S3CredentialStore;
import com.example.magrathea.s3api.security.S3SecurityAuthorizer;
import com.example.magrathea.s3api.security.S3SecurityProperties;
import com.example.magrathea.s3api.security.S3SigV4Verifier;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import reactor.core.publisher.Mono;
import works.magrathea.security.identity.AuthenticatedIdentity;
import works.magrathea.security.identity.AuthorizationDecision;
import works.magrathea.security.identity.CallerType;
import works.magrathea.security.identity.DelegationContext;
import works.magrathea.security.identity.ExplicitAccountLink;
import works.magrathea.security.identity.FederatedSubject;
import works.magrathea.security.identity.IdentityProvenance;
import works.magrathea.security.identity.PrincipalId;
import works.magrathea.security.ports.SecurityAuditPort;
import works.magrathea.security.ports.TokenRevocationPort;

public final class MagratheaSecurityG04Steps {

    private static final Instant NOW = Instant.parse("2026-12-26T22:10:00Z");
    private static final PrincipalId ADMIN_ID = PrincipalId.parseUuid("00000000-0000-4000-8000-000000000001");
    private static final PrincipalId READER_ID = PrincipalId.parseUuid("10000000-0000-4000-8000-000000000011");
    private static final PrincipalId WORKLOAD_ID = PrincipalId.parseUuid("10000000-0000-4000-8000-000000000022");
    private static final PrincipalId GATEWAY_ID = PrincipalId.parseUuid("10000000-0000-4000-8000-0000000000ff");
    private static final PrincipalId DEV_ID = PrincipalId.parseUuid("00000000-0000-4000-8000-000000000de7");

    private S3SigV4Verifier sigV4Verifier;
    private ObjectStoreApplicationAuthorizer strictAuthorizer;
    private ObjectStoreApplicationAuthorizer developerAuthorizer;
    private AdminSecurityIdentityBridge strictAdminBridge;
    private AdminSecurityIdentityBridge developerAdminBridge;
    private Set<String> revokedTokens;
    private AtomicInteger persistedWrites;
    private AtomicInteger persistedAdminMutations;
    private S3SigV4Verifier.VerificationResult sigV4Result;

    @Given("an Object Storage security setup with SigV4 credentials, bucket policies, explicit deny, and Admin scopes")
    public void configureStorageSecurity() throws Exception {
        revokedTokens = ConcurrentHashMap.newKeySet();
        persistedWrites = new AtomicInteger();
        persistedAdminMutations = new AtomicInteger();

        S3SecurityProperties props = new S3SecurityProperties();
        props.setEnabled(true);
        props.setRegion("us-east-1");

        S3SecurityProperties.Credential readerCred = new S3SecurityProperties.Credential();
        readerCred.setAccessKey("AKIA-READER-G04");
        readerCred.setSecretKey("secret-reader-key-g04");
        readerCred.setPrincipal("reader-principal");
        props.setCredentials(List.of(readerCred));

        S3SecurityProperties.AllowRule allowReaderGet = new S3SecurityProperties.AllowRule();
        allowReaderGet.setPrincipal("reader-principal");
        allowReaderGet.setAction("s3:GetObject");
        allowReaderGet.setBucket("media");
        allowReaderGet.setKeyPrefix("public/");

        S3SecurityProperties.AllowRule allowWorkloadPut = new S3SecurityProperties.AllowRule();
        allowWorkloadPut.setPrincipal("ci-workload");
        allowWorkloadPut.setAction("s3:PutObject");
        allowWorkloadPut.setBucket("media");
        allowWorkloadPut.setKeyPrefix("builds/");

        S3SecurityProperties.AllowRule allowReaderAll = new S3SecurityProperties.AllowRule();
        allowReaderAll.setPrincipal("reader-principal");
        allowReaderAll.setAction("s3:GetObject");
        allowReaderAll.setBucket("media");
        allowReaderAll.setKeyPrefix("restricted/");
        props.setAllowRules(List.of(allowReaderGet, allowWorkloadPut, allowReaderAll));

        S3SecurityProperties.AllowRule explicitDenyRestricted = new S3SecurityProperties.AllowRule();
        explicitDenyRestricted.setPrincipal("reader-principal");
        explicitDenyRestricted.setAction("s3:GetObject");
        explicitDenyRestricted.setBucket("media");
        explicitDenyRestricted.setKeyPrefix("restricted/");
        props.setDenyRules(List.of(explicitDenyRestricted));

        Path tempKeyFile = Files.createTempFile("magrathea-g04-s3-", ".key");
        Files.deleteIfExists(tempKeyFile);
        LocalS3KeyManagementService kms = new LocalS3KeyManagementService(tempKeyFile);
        S3CredentialStore credentialStore = new S3CredentialStore(props, kms);
        sigV4Verifier = new S3SigV4Verifier(props, credentialStore);
        S3SecurityAuthorizer s3Authorizer = new S3SecurityAuthorizer(props);

        TokenRevocationPort revocationPort = (issuer, tokenId) -> Mono.just(revokedTokens.contains(tokenId));
        Clock fixedClock = Clock.fixed(NOW, ZoneOffset.UTC);

        strictAuthorizer = new ObjectStoreApplicationAuthorizer(
                s3Authorizer, revocationPort, SecurityAuditPort.noOp(), false, fixedClock);
        developerAuthorizer = new ObjectStoreApplicationAuthorizer(
                s3Authorizer, revocationPort, SecurityAuditPort.noOp(), true, fixedClock);
        strictAdminBridge = new AdminSecurityIdentityBridge(revocationPort, false, fixedClock);
        developerAdminBridge = new AdminSecurityIdentityBridge(revocationPort, true, fixedClock);
    }

    @When("a native SigV4 client signs a valid GET request for an allowed object")
    public void signAndVerifySigV4Get() throws Exception {
        Instant now = Instant.now();
        String amzDate = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC).format(now);
        String shortDate = DateTimeFormatter.BASIC_ISO_DATE.withZone(ZoneOffset.UTC).format(now);
        String emptySha256 = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(new byte[0]));
        String host = "localhost:8080";
        String canonicalRequest = "GET\n/media/public/hello.txt\n\n"
                + "host:" + host + "\n"
                + "x-amz-content-sha256:" + emptySha256 + "\n"
                + "x-amz-date:" + amzDate + "\n\n"
                + "host;x-amz-content-sha256;x-amz-date\n"
                + emptySha256;
        String hashedCanonical = HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(canonicalRequest.getBytes(StandardCharsets.UTF_8)));
        String scope = shortDate + "/us-east-1/s3/aws4_request";
        String stringToSign = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hashedCanonical;
        byte[] kDate = hmac("AWS4secret-reader-key-g04".getBytes(StandardCharsets.UTF_8), shortDate);
        byte[] kRegion = hmac(kDate, "us-east-1");
        byte[] kService = hmac(kRegion, "s3");
        byte[] kSigning = hmac(kService, "aws4_request");
        String signature = HexFormat.of().formatHex(hmac(kSigning, stringToSign));

        String authHeader = "AWS4-HMAC-SHA256 Credential=AKIA-READER-G04/" + scope
                + ", SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=" + signature;

        MockServerHttpRequest request = MockServerHttpRequest.get("http://" + host + "/media/public/hello.txt")
                .header("Host", host)
                .header("X-Amz-Date", amzDate)
                .header("X-Amz-Content-Sha256", emptySha256)
                .header("Authorization", authHeader)
                .build();
        sigV4Result = sigV4Verifier.verify(request);
    }

    @Then("SigV4 verification succeeds and the unified ObjectStoreApplicationAuthorizer allows the read")
    public void verifySigV4AndUnifiedAllow() {
        if (sigV4Result == null || !sigV4Result.allowed()) {
            throw new AssertionError("Expected native SigV4 verification to succeed, got: " + sigV4Result);
        }
        AuthenticatedIdentity sigV4Identity = new AuthenticatedIdentity(
                READER_ID,
                CallerType.HUMAN,
                IdentityProvenance.SIGV4,
                Optional.empty(),
                Optional.empty(),
                Optional.of(sigV4Result.principal()),
                NOW,
                Map.of(ObjectStoreApplicationAuthorizer.S3_PRINCIPAL_ATTRIBUTE, sigV4Result.principal()));
        AuthorizationDecision decision = strictAuthorizer.evaluate(
                sigV4Identity,
                new ObjectStoreApplicationAuthorizer.Target("media", "public/hello.txt", null, "s3-http"),
                "s3:GetObject").block();
        if (decision == null || !decision.isAllowed()) {
            throw new AssertionError("Expected unified authorizer to allow SigV4 read, got: " + decision);
        }
    }

    @Then("an authenticated read-only principal is denied on {string} with zero persistent writes")
    public void verifyReadOnlyDeniedOnPut(String action) {
        AuthenticatedIdentity reader = new AuthenticatedIdentity(
                READER_ID,
                CallerType.HUMAN,
                IdentityProvenance.SIGV4,
                Optional.empty(),
                Optional.empty(),
                Optional.of("reader-principal"),
                NOW,
                Map.of(ObjectStoreApplicationAuthorizer.S3_PRINCIPAL_ATTRIBUTE, "reader-principal"));
        boolean denied = false;
        try {
            strictAuthorizer.guardOperation(
                    reader,
                    new ObjectStoreApplicationAuthorizer.Target("media", "public/forbidden.bin", null, "s3-http"),
                    action,
                    () -> Mono.fromCallable(persistedWrites::incrementAndGet)).block();
        } catch (ObjectStoreApplicationAuthorizer.ObjectStoreAuthorizationDeniedException expected) {
            denied = true;
        }
        if (!denied || persistedWrites.get() != 0) {
            throw new AssertionError("Denied PutObject must fail closed with 0 persistent writes, writes=" + persistedWrites.get());
        }
    }

    @Then("a delegated Samba VFS gateway ingress and a WebDAV ingress cannot bypass the S3 explicit-deny policy")
    public void verifyNoCrossIngressBypass() {
        DelegationContext sambaDelegation = new DelegationContext(
                GATEWAY_ID, CallerType.SERVICE_GATEWAY, IdentityProvenance.MTLS_WORKLOAD,
                NOW, Set.of("s3:GetObject"), 1);
        AuthenticatedIdentity delegatedIdentity = new AuthenticatedIdentity(
                READER_ID,
                CallerType.HUMAN,
                IdentityProvenance.DELEGATED_GATEWAY,
                Optional.empty(),
                Optional.of(sambaDelegation),
                Optional.of("reader-principal"),
                NOW,
                Map.of(ObjectStoreApplicationAuthorizer.S3_PRINCIPAL_ATTRIBUTE, "reader-principal"));

        AuthorizationDecision sambaDecision = strictAuthorizer.evaluate(
                delegatedIdentity,
                new ObjectStoreApplicationAuthorizer.Target("media", "restricted/secret.doc", null, "samba-vfs-gateway"),
                "s3:GetObject").block();
        AuthorizationDecision webdavDecision = strictAuthorizer.evaluate(
                delegatedIdentity,
                new ObjectStoreApplicationAuthorizer.Target("media", "restricted/secret.doc", null, "webdav"),
                "s3:GetObject").block();

        if (sambaDecision == null || sambaDecision.isAllowed()
                || webdavDecision == null || webdavDecision.isAllowed()) {
            throw new AssertionError("Alternate ingresses must never bypass explicit S3 deny policy");
        }
    }

    @Then("a workload identity is allowed for authorized bucket writes until revoked, after which writes are denied with zero persistence")
    public void verifyWorkloadAndRevocation() {
        AuthenticatedIdentity workload = new AuthenticatedIdentity(
                WORKLOAD_ID,
                CallerType.WORKLOAD,
                IdentityProvenance.MTLS_WORKLOAD,
                Optional.empty(),
                Optional.empty(),
                Optional.of("ci-workload"),
                NOW,
                Map.of(
                        ObjectStoreApplicationAuthorizer.S3_PRINCIPAL_ATTRIBUTE, "ci-workload",
                        "token.id", "workload-session-1"));

        Integer countAfterAllow = strictAuthorizer.guardOperation(
                workload,
                new ObjectStoreApplicationAuthorizer.Target("media", "builds/app.jar", null, "application"),
                "s3:PutObject",
                () -> Mono.fromCallable(persistedWrites::incrementAndGet)).block();
        if (countAfterAllow == null || countAfterAllow != 1) {
            throw new AssertionError("Expected authorized workload write to persist once");
        }

        revokedTokens.add("workload-session-1");
        boolean deniedAfterRevoke = false;
        try {
            strictAuthorizer.guardOperation(
                    workload,
                    new ObjectStoreApplicationAuthorizer.Target("media", "builds/app2.jar", null, "application"),
                    "s3:PutObject",
                    () -> Mono.fromCallable(persistedWrites::incrementAndGet)).block();
        } catch (ObjectStoreApplicationAuthorizer.ObjectStoreAuthorizationDeniedException expected) {
            deniedAfterRevoke = true;
        }
        if (!deniedAfterRevoke || persistedWrites.get() != 1) {
            throw new AssertionError("Revoked workload must be denied with no additional persistent writes");
        }
    }

    @Then("an OIDC federated Admin caller with read-only scope can read admin state but is denied admin mutations with zero persistent effects")
    public void verifyOidcAdminReadVsWrite() {
        ExplicitAccountLink link = new ExplicitAccountLink(
                new FederatedSubject("https://keycloak.homelab.test/realms/magrathea", "ops-reader"),
                READER_ID, NOW, ADMIN_ID);
        AuthenticatedIdentity oidcAdminReader = new AuthenticatedIdentity(
                link.principalId(),
                CallerType.HUMAN,
                IdentityProvenance.OIDC_FEDERATED,
                Optional.of(link.federatedSubject()),
                Optional.empty(),
                Optional.of("ops-reader"),
                NOW,
                Map.of("scopes", AdminSecurityConfig.READ_AUTHORITY, "token.id", "jti-admin-1"));

        AuthorizationDecision readDecision = strictAdminBridge.evaluate(
                oidcAdminReader, "/admin/cluster", AdminSecurityIdentityBridge.AdminAction.READ).block();
        if (readDecision == null || !readDecision.isAllowed()) {
            throw new AssertionError("OIDC admin reader should be allowed READ");
        }

        boolean writeDenied = false;
        try {
            strictAdminBridge.guardAdminOperation(
                    oidcAdminReader,
                    "/admin/buckets/compact",
                    AdminSecurityIdentityBridge.AdminAction.WRITE,
                    () -> Mono.fromCallable(persistedAdminMutations::incrementAndGet)).block();
        } catch (IllegalStateException expected) {
            writeDenied = true;
        }
        if (!writeDenied || persistedAdminMutations.get() != 0) {
            throw new AssertionError("Read-only OIDC admin caller must not mutate durable state");
        }
    }

    @Then("standalone LAN homelab operation succeeds only when the developer profile is explicitly enabled while default mode fails closed")
    public void verifyDeveloperProfileStandalone() {
        AuthenticatedIdentity devIdentity = AuthenticatedIdentity.developerProfile(DEV_ID, "homelab-dev", NOW);
        ObjectStoreApplicationAuthorizer.Target target =
                new ObjectStoreApplicationAuthorizer.Target("media", "homelab/test.txt", null, "s3-http");

        if (strictAuthorizer.evaluate(devIdentity, target, "s3:PutObject").block().isAllowed()) {
            throw new AssertionError("Default strict mode must reject DEVELOPER_PROFILE fail-closed");
        }
        if (strictAdminBridge.evaluate(devIdentity, "/admin/health", AdminSecurityIdentityBridge.AdminAction.WRITE)
                .block().isAllowed()) {
            throw new AssertionError("Default strict Admin bridge must reject DEVELOPER_PROFILE fail-closed");
        }
        if (!developerAuthorizer.evaluate(devIdentity, target, "s3:PutObject").block().isAllowed()) {
            throw new AssertionError("Explicit opt-in developer profile must allow standalone LAN/homelab operation");
        }
        if (!developerAdminBridge.evaluate(devIdentity, "/admin/cluster", AdminSecurityIdentityBridge.AdminAction.WRITE)
                .block().isAllowed()) {
            throw new AssertionError("Explicit opt-in developer profile must allow standalone Admin operation");
        }
    }

    private static byte[] hmac(byte[] key, String data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
    }
}
