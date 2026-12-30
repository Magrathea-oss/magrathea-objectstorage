package com.example.magrathea.identityaccess.infrastructure;

import com.example.magrathea.identityaccess.application.service.ReactiveIdentityFederationService;
import com.example.magrathea.identityaccess.domain.HybridKemSessionAgreement;
import com.example.magrathea.identityaccess.domain.IdentityFederationExceptions.InvalidWebIdentityTokenException;
import com.example.magrathea.identityaccess.domain.IdentityFederationExceptions.KerberosAuthenticationException;
import com.example.magrathea.identityaccess.domain.IdentityFederationExceptions.PostQuantumVerificationException;
import com.example.magrathea.identityaccess.domain.PostQuantumSealReceipt;
import com.example.magrathea.identityaccess.domain.ProvisionedCertificate;
import com.example.magrathea.identityaccess.domain.StsTemporaryCredentials;
import com.example.magrathea.identityaccess.infrastructure.directory.BuiltInLdapAndKerberosKdcAdapter;
import com.example.magrathea.identityaccess.infrastructure.oidc.BuiltInOidcTokenVerifierAdapter;
import com.example.magrathea.identityaccess.infrastructure.pki.LocalCaCertificateProvisioningAdapter;
import com.example.magrathea.identityaccess.infrastructure.pqc.NistPostQuantumCryptoEngine;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMParameters;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PostQuantumAndFederationInfrastructureTest {

    @Test
    void nistFips203MlKem768And1024DeterministicKatAndTamperImplicitRejection() {
        byte[] d = new byte[32];
        byte[] z = new byte[32];
        byte[] m = new byte[32];
        for (int i = 0; i < 32; i++) {
            d[i] = (byte) (i + 1);
            z[i] = (byte) (0xA0 ^ i);
            m[i] = (byte) (0x55 + i);
        }

        var kat768a = NistPostQuantumCryptoEngine.runDeterministicMlKemKat(MLKEMParameters.ml_kem_768, d, z, m);
        var kat768b = NistPostQuantumCryptoEngine.runDeterministicMlKemKat(MLKEMParameters.ml_kem_768, d, z, m);
        assertEquals(1184, kat768a.publicKeyBytes());
        assertEquals(1088, kat768a.ciphertextBytes());
        assertTrue(kat768a.encapsulationDecapsulationMatch());
        assertTrue(kat768a.tamperedCiphertextImplicitlyRejected());
        assertEquals(kat768a.sharedSecretHex(), kat768b.sharedSecretHex());

        var kat1024 = NistPostQuantumCryptoEngine.runDeterministicMlKemKat(MLKEMParameters.ml_kem_1024, d, z, m);
        assertEquals(1568, kat1024.publicKeyBytes());
        assertEquals(1568, kat1024.ciphertextBytes());
        assertTrue(kat1024.encapsulationDecapsulationMatch());
        assertTrue(kat1024.tamperedCiphertextImplicitlyRejected());
    }

    @Test
    void hybridEd25519MlDsa65AndSlhDsaSealRejectsTamperingOnEveryComponentFailClosed() {
        NistPostQuantumCryptoEngine engine = new NistPostQuantumCryptoEngine();
        byte[] auditCheckpoint = "audit-root-sha256:9f86d081884c7d659a2feaa0c55ad015".getBytes(StandardCharsets.UTF_8);

        PostQuantumSealReceipt receipt = engine.seal("audit-log-checkpoint", "epoch-42", auditCheckpoint, true);
        assertTrue(receipt.hasSlhDsaAnchor());
        assertDoesNotThrow(() -> engine.verifySealFailClosed(receipt, auditCheckpoint));

        // 1. Tamper payload
        byte[] badPayload = auditCheckpoint.clone();
        badPayload[0] ^= 0x01;
        assertThrows(PostQuantumVerificationException.class,
            () -> engine.verifySealFailClosed(receipt, badPayload));

        // 2. Tamper classical Ed25519 component ONLY
        byte[] edBytes = Base64.getDecoder().decode(receipt.classicalEd25519SigB64());
        edBytes[4] ^= 0x1F;
        PostQuantumSealReceipt badEd = new PostQuantumSealReceipt(
            receipt.sealDomain(), receipt.subjectId(), receipt.payloadSha384Hex(),
            receipt.hybridSignatureAlgorithm(),
            Base64.getEncoder().encodeToString(edBytes),
            receipt.pqcMlDsaSigB64(), receipt.slhDsaAnchorSigB64(),
            receipt.keyGeneration(), receipt.sealedAt());
        assertThrows(PostQuantumVerificationException.class,
            () -> engine.verifySealFailClosed(badEd, auditCheckpoint));

        // 3. Tamper FIPS 204 ML-DSA-65 component ONLY
        byte[] mlBytes = Base64.getDecoder().decode(receipt.pqcMlDsaSigB64());
        mlBytes[10] ^= 0x3C;
        PostQuantumSealReceipt badMlDsa = new PostQuantumSealReceipt(
            receipt.sealDomain(), receipt.subjectId(), receipt.payloadSha384Hex(),
            receipt.hybridSignatureAlgorithm(),
            receipt.classicalEd25519SigB64(),
            Base64.getEncoder().encodeToString(mlBytes),
            receipt.slhDsaAnchorSigB64(),
            receipt.keyGeneration(), receipt.sealedAt());
        assertThrows(PostQuantumVerificationException.class,
            () -> engine.verifySealFailClosed(badMlDsa, auditCheckpoint));

        // 4. Tamper FIPS 205 SLH-DSA-SHA2-128s root anchor ONLY
        byte[] slhBytes = Base64.getDecoder().decode(receipt.slhDsaAnchorSigB64());
        slhBytes[20] ^= 0x77;
        PostQuantumSealReceipt badSlh = new PostQuantumSealReceipt(
            receipt.sealDomain(), receipt.subjectId(), receipt.payloadSha384Hex(),
            receipt.hybridSignatureAlgorithm(),
            receipt.classicalEd25519SigB64(),
            receipt.pqcMlDsaSigB64(),
            Base64.getEncoder().encodeToString(slhBytes),
            receipt.keyGeneration(), receipt.sealedAt());
        assertThrows(PostQuantumVerificationException.class,
            () -> engine.verifySealFailClosed(badSlh, auditCheckpoint));
    }

    @Test
    void hybridX25519MlKem768SessionAndZeroCopyMlKem1024HeaderRewrapWorkAcrossGenerations() {
        NistPostQuantumCryptoEngine engine = new NistPostQuantumCryptoEngine();

        byte[] bundle = engine.exportResponderHybridPublicBundle();
        HybridKemSessionAgreement init = engine.initiateHybridX25519MlKem768(bundle, "wan-site-a-to-site-b");
        byte[] responderKey = engine.decapsulateHybridX25519MlKem768(
            init.initiatorX25519PublicB64(), init.mlKem768CiphertextB64(), "wan-site-a-to-site-b");
        assertArrayEquals(init.derivedSessionKey32(), responderKey);

        // Zero-copy manifest DEK header re-wrapping
        byte[] originalDek = new byte[32];
        new SecureRandom().nextBytes(originalDek);
        String binding = "bucket-defense/top-secret.parquet#v1";

        byte[] classicalHeader = engine.wrapDekClassicalAes256Gcm(originalDek, binding);
        int gen2 = engine.rotateSigningAndKemGeneration();
        assertEquals(2, gen2);

        byte[] hybridPqcHeader = engine.rewrapClassicalHeaderToHybridMlKem1024ZeroCopy(classicalHeader, binding);
        byte[] recoveredDek = engine.unwrapHybridMlKem1024Header(hybridPqcHeader, binding);
        assertArrayEquals(originalDek, recoveredDek);

        // Wrong resource binding must fail closed
        assertThrows(PostQuantumVerificationException.class,
            () -> engine.unwrapHybridMlKem1024Header(hybridPqcHeader, "bucket-defense/other.parquet#v1"));
    }

    @Test
    void oidcLdapKerberosAndLocalPkiFederationEndToEnd() {
        Clock clock = Clock.systemUTC();
        NistPostQuantumCryptoEngine pqc = new NistPostQuantumCryptoEngine();
        BuiltInOidcTokenVerifierAdapter oidc = new BuiltInOidcTokenVerifierAdapter(clock);
        BuiltInLdapAndKerberosKdcAdapter dirKdc = new BuiltInLdapAndKerberosKdcAdapter();
        dirKdc.registerEmbeddedLdapUser("alice", "S3cret#Homelab!", "Alice Ops", List.of("storage-admins"));

        ReactiveIdentityFederationService sts = new ReactiveIdentityFederationService(oidc, dirKdc, clock);

        // 1. Post-Quantum ML-DSA-65 signed OIDC JWT -> STS ASIA credentials
        String pqcJwt = oidc.issueSignedToken("alice@magrathea.local", "magrathea-s3", List.of("analysts"), Duration.ofMinutes(15), true);
        StsTemporaryCredentials oidcCreds = sts.assumeRoleWithWebIdentity(
            "arn:aws:iam::000000000000:role/LakehouseAnalyst", "alice-session", pqcJwt, 900).block();
        assertNotNull(oidcCreds);
        assertTrue(oidcCreds.accessKeyId().startsWith("ASIA"));
        assertTrue(sts.validateSessionToken(oidcCreds.accessKeyId(), oidcCreds.sessionToken()).isPresent());

        // Expired JWT must fail closed
        String expiredJwt = oidc.issueSignedToken("alice", "magrathea-s3", List.of(), Duration.ofSeconds(-10), false);
        assertThrows(InvalidWebIdentityTokenException.class,
            () -> sts.assumeRoleWithWebIdentity(null, "s", expiredJwt, 900).block());

        // 2. Embedded LDAP bind -> STS ASIA credentials
        StsTemporaryCredentials ldapCreds = sts.assumeRoleWithLdap("alice", "S3cret#Homelab!", null, 900).block();
        assertNotNull(ldapCreds);
        assertEquals("storage-admins", ldapCreds.principalTags().get("groups"));

        // 3. Built-in Kerberos KDC SPNEGO ticket -> STS ASIA credentials & tamper rejection
        String spnego = dirKdc.issueSpnegoServiceTicket("bob", BuiltInLdapAndKerberosKdcAdapter.DEFAULT_SERVICE_PRINCIPAL, Duration.ofMinutes(30));
        StsTemporaryCredentials krbCreds = sts.assumeRoleWithKerberosSpnego(
            spnego, BuiltInLdapAndKerberosKdcAdapter.DEFAULT_SERVICE_PRINCIPAL, null, 900).block();
        assertNotNull(krbCreds);
        assertEquals("bob@MAGRATHEA.LOCAL", krbCreds.principalSubject());

        assertThrows(KerberosAuthenticationException.class,
            () -> sts.assumeRoleWithKerberosSpnego(spnego, "HTTP/wrong-host@MAGRATHEA.LOCAL", null, 900).block());

        // 4. Standalone Local CA X.509 provisioning with ML-DSA-65 composite subject binding
        LocalCaCertificateProvisioningAdapter ca = new LocalCaCertificateProvisioningAdapter(pqc, clock);
        ProvisionedCertificate cert = ca.provisionCertificate(
            "node1.magrathea.local", List.of("node1.magrathea.local", "127.0.0.1"), Duration.ofDays(30)).block();
        assertNotNull(cert);
        assertTrue(cert.pemCertificate().contains("BEGIN CERTIFICATE"));
        assertFalse(cert.pqcSubjectSignatureB64().isBlank());
    }
}
