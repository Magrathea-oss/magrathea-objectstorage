package com.example.magrathea.s3api.security;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static com.example.magrathea.s3api.security.S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW;
import static com.example.magrathea.s3api.security.S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY;
import static com.example.magrathea.s3api.security.S3IamPolicyEngine.PolicyDecision.IMPLICIT_DENY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3IamPolicyEngineAndKmsProviderTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Test
    void evaluatesIpv4AndIpv6CidrConditionsWithoutDnsLookups() {
        String policy = """
            {
              "Version": "2012-10-17",
              "Statement": [
                {
                  "Effect": "Allow",
                  "Principal": {"AWS": "arn:aws:iam::111122223333:user/alice"},
                  "Action": "s3:GetObject",
                  "Resource": "arn:aws:s3:::corp-data/*",
                  "Condition": {
                    "IpAddress": {"aws:SourceIp": ["10.42.0.0/16", "2001:db8:abcd::/48"]},
                    "NotIpAddress": {"aws:SourceIp": "10.42.99.0/24"}
                  }
                }
              ]
            }
            """;

        assertEquals(EXPLICIT_ALLOW, S3IamPolicyEngine.evaluateBucketPolicy(
            policy, ctxWithIp("alice", "arn:aws:iam::111122223333:user/alice", "111122223333", "10.42.12.5")));
        assertEquals(EXPLICIT_ALLOW, S3IamPolicyEngine.evaluateBucketPolicy(
            policy, ctxWithIp("alice", "arn:aws:iam::111122223333:user/alice", "111122223333", "2001:db8:abcd:0001::42")));
        assertEquals(EXPLICIT_ALLOW, S3IamPolicyEngine.evaluateBucketPolicy(
            policy, ctxWithIp("alice", "arn:aws:iam::111122223333:user/alice", "111122223333", "::ffff:10.42.5.9")));
        assertEquals(IMPLICIT_DENY, S3IamPolicyEngine.evaluateBucketPolicy(
            policy, ctxWithIp("alice", "arn:aws:iam::111122223333:user/alice", "111122223333", "10.42.99.14")));
        assertEquals(IMPLICIT_DENY, S3IamPolicyEngine.evaluateBucketPolicy(
            policy, ctxWithIp("alice", "arn:aws:iam::111122223333:user/alice", "111122223333", "192.168.1.25")));
        assertEquals(IMPLICIT_DENY, S3IamPolicyEngine.evaluateBucketPolicy(
            policy, ctxWithIp("alice", "arn:aws:iam::111122223333:user/alice", "111122223333", "not-an-ip.invalid")));
    }

    @Test
    void evaluatesPolicyVariableInterpolationHomeDirectoriesAndTypedConditions() {
        String iamPolicy = """
            {
              "Version": "2012-10-17",
              "Statement": [
                {
                  "Effect": "Allow",
                  "Action": ["s3:ListBucket"],
                  "Resource": "arn:aws:s3:::home-bucket",
                  "Condition": {
                    "StringLike": {"s3:prefix": "${aws:username}/*"},
                    "NumericLessThanEquals": {"s3:max-keys": 100}
                  }
                },
                {
                  "Effect": "Allow",
                  "Action": ["s3:GetObject", "s3:PutObject"],
                  "Resource": "arn:aws:s3:::home-bucket/${aws:username}/*",
                  "Condition": {
                    "DateGreaterThanEquals": {"aws:CurrentTime": "2026-01-01T00:00:00Z"},
                    "DateLessThan": {"aws:CurrentTime": "2027-01-01T00:00:00Z"},
                    "ForAllValues:StringEquals": {"s3:RequestObjectTagKeys": ["env", "owner"]},
                    "StringEqualsIfExists": {"s3:x-amz-storage-class": "STANDARD"}
                  }
                },
                {
                  "Effect": "Deny",
                  "Action": "s3:*",
                  "Resource": "*",
                  "Condition": {
                    "Bool": {"aws:SecureTransport": "false"}
                  }
                }
              ]
            }
            """;

        var listAllowed = new S3IamPolicyEngine.PolicyEvalContext(
            "alice", "AKIAALICE", "arn:aws:iam::111122223333:user/engineering/alice", "111122223333", true,
            "s3:ListBucket", "home-bucket", "", "111122223333", false,
            Map.of(
                "s3:prefix", List.of("alice/docs/"),
                "s3:max-keys", List.of("50"),
                "aws:SecureTransport", List.of("true")));
        assertEquals(EXPLICIT_ALLOW, S3IamPolicyEngine.evaluateIamPolicy(iamPolicy, listAllowed));

        var listOtherUserPrefix = new S3IamPolicyEngine.PolicyEvalContext(
            "alice", "AKIAALICE", "arn:aws:iam::111122223333:user/engineering/alice", "111122223333", true,
            "s3:ListBucket", "home-bucket", "", "111122223333", false,
            Map.of(
                "s3:prefix", List.of("bob/docs/"),
                "s3:max-keys", List.of("50"),
                "aws:SecureTransport", List.of("true")));
        assertEquals(IMPLICIT_DENY, S3IamPolicyEngine.evaluateIamPolicy(iamPolicy, listOtherUserPrefix));

        var putOwnHomeTls = new S3IamPolicyEngine.PolicyEvalContext(
            "alice", "AKIAALICE", "arn:aws:iam::111122223333:user/engineering/alice", "111122223333", true,
            "s3:PutObject", "home-bucket", "alice/report.parquet", "111122223333", false,
            Map.of(
                "aws:CurrentTime", List.of("2026-06-15T12:00:00Z"),
                "aws:SecureTransport", List.of("true"),
                "s3:RequestObjectTagKeys", List.of("env", "owner")));
        assertEquals(EXPLICIT_ALLOW, S3IamPolicyEngine.evaluateIamPolicy(iamPolicy, putOwnHomeTls));

        var putPlainHttpDenied = new S3IamPolicyEngine.PolicyEvalContext(
            "alice", "AKIAALICE", "arn:aws:iam::111122223333:user/engineering/alice", "111122223333", true,
            "s3:PutObject", "home-bucket", "alice/report.parquet", "111122223333", false,
            Map.of(
                "aws:CurrentTime", List.of("2026-06-15T12:00:00Z"),
                "aws:SecureTransport", List.of("false"),
                "s3:RequestObjectTagKeys", List.of("env")));
        assertEquals(EXPLICIT_DENY, S3IamPolicyEngine.evaluateIamPolicy(iamPolicy, putPlainHttpDenied));
    }

    @Test
    void enforcesRestrictPublicBucketsAndPreservesUnmappedArnFailClosedContract() {
        String wildcardAllow = """
            {
              "Version": "2012-10-17",
              "Statement": [{
                "Effect": "Allow",
                "Principal": "*",
                "Action": "s3:GetObject",
                "Resource": "arn:aws:s3:::public-assets/*"
              }]
            }
            """;

        var crossAccountRestricted = new S3IamPolicyEngine.PolicyEvalContext(
            "ext-user", "AKIAEXT", "arn:aws:iam::999988887777:user/ext", "999988887777", true,
            "s3:GetObject", "public-assets", "logo.png", "111122223333", true, Map.of());
        assertEquals(IMPLICIT_DENY, S3IamPolicyEngine.evaluateBucketPolicy(wildcardAllow, crossAccountRestricted));

        var ownerAccountRestricted = new S3IamPolicyEngine.PolicyEvalContext(
            "owner-user", "AKIAOWN", "arn:aws:iam::111122223333:user/owner", "111122223333", true,
            "s3:GetObject", "public-assets", "logo.png", "111122223333", true, Map.of());
        assertEquals(EXPLICIT_ALLOW, S3IamPolicyEngine.evaluateBucketPolicy(wildcardAllow, ownerAccountRestricted));

        String arnScopedDeny = """
            {
              "Version": "2012-10-17",
              "Statement": [{
                "Effect": "Deny",
                "Principal": {"AWS": "arn:aws:iam::999900001111:root"},
                "Action": "s3:PutObject",
                "Resource": "arn:aws:s3:::secure-ingest/incoming/*",
                "Condition": {"StringEquals": {"aws:PrincipalArn": "arn:aws:iam::999900001111:root"}}
              }]
            }
            """;

        // Legacy unmapped short principal (REQ-SEC-019): fails closed to EXPLICIT_DENY
        var unmappedLegacy = S3IamPolicyEngine.PolicyEvalContext.minimal(
            "tenant-a-writer", "s3:PutObject", "secure-ingest", "incoming/file.csv");
        assertEquals(EXPLICIT_DENY, S3IamPolicyEngine.evaluateBucketPolicy(arnScopedDeny, unmappedLegacy));

        // Mapped principal in different account (111122223333): deterministically NOT matched by 999900001111 deny
        var mappedOtherAccount = new S3IamPolicyEngine.PolicyEvalContext(
            "alice", "AKIAALICE", "arn:aws:iam::111122223333:user/alice", "111122223333", true,
            "s3:PutObject", "secure-ingest", "incoming/file.csv", "111122223333", false, Map.of());
        assertEquals(IMPLICIT_DENY, S3IamPolicyEngine.evaluateBucketPolicy(arnScopedDeny, mappedOtherAccount));

        // Mapped target root principal (999900001111): deterministically matched by deny
        var mappedDeniedAccount = new S3IamPolicyEngine.PolicyEvalContext(
            "foreign-root", "AKIAFOREIGN", "arn:aws:iam::999900001111:root", "999900001111", true,
            "s3:PutObject", "secure-ingest", "incoming/file.csv", "111122223333", false, Map.of());
        assertEquals(EXPLICIT_DENY, S3IamPolicyEngine.evaluateBucketPolicy(arnScopedDeny, mappedDeniedAccount));
    }

    @Test
    void vaultTransitMasterKeyProviderWrapsRotatesAndReloadsKeyRingWithZeroDataPlaneNetworkHops(
            @TempDir Path tempDir) throws Exception {
        byte[] vaultKekBytes = new byte[32];
        new SecureRandom().nextBytes(vaultKekBytes);
        SecretKey vaultKek = new SecretKeySpec(vaultKekBytes, "AES");
        AtomicInteger vaultRequests = new AtomicInteger();

        HttpServer mockVault = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockVault.createContext("/v1/transit/encrypt/magrathea-s3-master", exchange ->
            handleVaultTransit(exchange, vaultKek, "s3-vault-token", true, vaultRequests));
        mockVault.createContext("/v1/transit/decrypt/magrathea-s3-master", exchange ->
            handleVaultTransit(exchange, vaultKek, "s3-vault-token", false, vaultRequests));
        mockVault.start();
        try {
            String baseUri = "http://127.0.0.1:" + mockVault.getAddress().getPort();
            HttpVaultTransitS3MasterKeyProvider provider = new HttpVaultTransitS3MasterKeyProvider(
                baseUri, "transit", "magrathea-s3-master", "s3-vault-token");

            Path keyFile = tempDir.resolve("s3-vault-wrapped.key");
            LocalS3KeyManagementService kms = new LocalS3KeyManagementService(keyFile, provider);
            assertEquals("vault-transit", kms.status().provider());
            assertEquals(1, vaultRequests.get(), "Initial key creation wraps once via Vault Transit");

            String diskInitial = Files.readString(keyFile, StandardCharsets.UTF_8).trim();
            assertTrue(diskInitial.startsWith("vault-transit:vault:v1:"),
                "Key file on disk must store only Vault Transit ciphertext, got: " + diskInitial);

            String secretV1 = kms.encryptSecret("super-secret-v1");
            byte[] payload180k = new byte[180_000];
            for (int i = 0; i < payload180k.length; i++) {
                payload180k[i] = (byte) ((i * 29 + 7) & 0xFF);
            }
            int requestsBeforeStream = vaultRequests.get();
            DefaultDataBufferFactory factory = new DefaultDataBufferFactory();
            byte[] streamCiphertext = joinBuffers(kms.encryptObjectStream(
                "vault-bucket", "multi-frame.bin",
                Flux.just(
                    factory.wrap(Arrays.copyOfRange(payload180k, 0, 70_000)),
                    factory.wrap(Arrays.copyOfRange(payload180k, 70_000, 180_000))),
                factory, null, null));
            byte[] decryptedPlaintext = joinBuffers(kms.decryptObjectStream(
                "vault-bucket", "multi-frame.bin",
                Flux.just(factory.wrap(streamCiphertext)),
                factory));
            assertArrayEquals(payload180k, decryptedPlaintext);
            assertEquals(requestsBeforeStream, vaultRequests.get(),
                "Per-object streaming SSE-S3 must perform zero external Vault HTTP calls");

            // Rotate key ring and verify both wrapped keys persist under MAGKEY1
            kms.rotate();
            String rotatedDisk = Files.readString(keyFile, StandardCharsets.UTF_8);
            assertTrue(rotatedDisk.startsWith("MAGKEY1\n"));
            assertEquals(2L, Arrays.stream(rotatedDisk.split("\\R"))
                .filter(line -> line.contains("=vault-transit:vault:v1:"))
                .count());

            String secretV2 = kms.encryptSecret("super-secret-v2");

            // Reload from disk in a fresh KMS instance: unwraps both generations via Vault Transit
            LocalS3KeyManagementService reloaded = new LocalS3KeyManagementService(keyFile, provider);
            assertEquals("super-secret-v1", reloaded.decryptSecret(secretV1));
            assertEquals("super-secret-v2", reloaded.decryptSecret(secretV2));
            assertArrayEquals(payload180k, joinBuffers(reloaded.decryptObjectStream(
                "vault-bucket", "multi-frame.bin",
                Flux.just(factory.wrap(streamCiphertext)),
                factory)));

            // Wrong Vault token fails closed
            HttpVaultTransitS3MasterKeyProvider badTokenProvider = new HttpVaultTransitS3MasterKeyProvider(
                baseUri, "transit", "magrathea-s3-master", "wrong-token");
            assertThrows(S3EncryptionException.class,
                () -> new LocalS3KeyManagementService(keyFile, badTokenProvider));
        } finally {
            mockVault.stop(0);
        }
    }

    private static S3IamPolicyEngine.PolicyEvalContext ctxWithIp(
            String principal, String arn, String account, String ip) {
        return new S3IamPolicyEngine.PolicyEvalContext(
            principal, "AKIATEST", arn, account, true,
            "s3:GetObject", "corp-data", "finance.parquet", "111122223333", false,
            Map.of("aws:SourceIp", List.of(ip)));
    }

    private static byte[] joinBuffers(Flux<DataBuffer> flux) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        flux.doOnNext(buf -> {
            byte[] b = new byte[buf.readableByteCount()];
            buf.read(b);
            out.writeBytes(b);
            DataBufferUtils.release(buf);
        }).blockLast();
        return out.toByteArray();
    }

    private static void handleVaultTransit(
            HttpExchange exchange,
            SecretKey kek,
            String expectedToken,
            boolean encryptMode,
            AtomicInteger counter) throws IOException {
        counter.incrementAndGet();
        String token = exchange.getRequestHeaders().getFirst("X-Vault-Token");
        if (!expectedToken.equals(token)) {
            byte[] denied = "{\"errors\":[\"permission denied\"]}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(403, denied.length);
            exchange.getResponseBody().write(denied);
            exchange.close();
            return;
        }
        try {
            JsonNode req = JSON.readTree(exchange.getRequestBody().readAllBytes());
            String responseJson;
            if (encryptMode) {
                byte[] plain = Base64.getDecoder().decode(req.path("plaintext").asString());
                byte[] nonce = new byte[12];
                new SecureRandom().nextBytes(nonce);
                Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
                cipher.init(Cipher.ENCRYPT_MODE, kek, new GCMParameterSpec(128, nonce));
                byte[] ct = cipher.doFinal(plain);
                byte[] packed = new byte[nonce.length + ct.length];
                System.arraycopy(nonce, 0, packed, 0, nonce.length);
                System.arraycopy(ct, 0, packed, nonce.length, ct.length);
                String vaultCt = "vault:v1:" + Base64.getEncoder().encodeToString(packed);
                responseJson = JSON.writeValueAsString(Map.of("data", Map.of("ciphertext", vaultCt)));
            } else {
                String vaultCt = req.path("ciphertext").asString();
                assertFalse(!vaultCt.startsWith("vault:v1:"));
                byte[] packed = Base64.getDecoder().decode(vaultCt.substring("vault:v1:".length()));
                byte[] nonce = Arrays.copyOfRange(packed, 0, 12);
                byte[] ct = Arrays.copyOfRange(packed, 12, packed.length);
                Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
                cipher.init(Cipher.DECRYPT_MODE, kek, new GCMParameterSpec(128, nonce));
                byte[] plain = cipher.doFinal(ct);
                String plainB64 = Base64.getEncoder().encodeToString(plain);
                responseJson = JSON.writeValueAsString(Map.of("data", Map.of("plaintext", plainB64)));
            }
            byte[] out = responseJson.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, out.length);
            exchange.getResponseBody().write(out);
        } catch (Exception e) {
            byte[] err = "{\"errors\":[\"crypto failure\"]}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(400, err.length);
            exchange.getResponseBody().write(err);
        } finally {
            exchange.close();
        }
    }
}
