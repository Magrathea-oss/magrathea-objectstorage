package com.example.magrathea.identityaccess.infrastructure.pki;

import com.example.magrathea.identityaccess.application.port.CertificateProvisioningPort;
import com.example.magrathea.identityaccess.domain.PostQuantumSealReceipt;
import com.example.magrathea.identityaccess.domain.ProvisionedCertificate;
import com.example.magrathea.identityaccess.infrastructure.pqc.NistPostQuantumCryptoEngine;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.X509CertificateHolder;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.ContentSigner;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import reactor.core.publisher.Mono;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Standalone local Root CA &amp; composite Post-Quantum subject-binding X.509 certificate
 * provisioner ({@code developer} homelab profile: zero external PKI server required).
 */
public final class LocalCaCertificateProvisioningAdapter implements CertificateProvisioningPort {

    private static final String CA_DN = "CN=Magrathea Local Homelab Root CA,O=Magrathea OSS";
    private static final Pattern IPV4_PATTERN = Pattern.compile("\\d+\\.\\d+\\.\\d+\\.\\d+");

    private final NistPostQuantumCryptoEngine pqcEngine;
    private final Clock clock;
    private final SecureRandom random = new SecureRandom();
    private final KeyPair caKeyPair;
    private final X509Certificate caCertificate;
    private final String caPem;

    public LocalCaCertificateProvisioningAdapter(NistPostQuantumCryptoEngine pqcEngine, Clock clock) {
        this.pqcEngine = Objects.requireNonNull(pqcEngine, "pqcEngine");
        this.clock = Objects.requireNonNullElseGet(clock, Clock::systemUTC);
        try {
            this.caKeyPair = generateP384KeyPair();
            Instant now = Instant.now(this.clock);
            X500Name issuer = new X500Name(CA_DN);
            JcaX509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(
                issuer,
                new BigInteger(128, random).abs().add(BigInteger.ONE),
                Date.from(now.minusSeconds(60)),
                Date.from(now.plus(Duration.ofDays(3650))),
                issuer,
                caKeyPair.getPublic());
            builder.addExtension(Extension.basicConstraints, true, new BasicConstraints(true));
            ContentSigner signer = new JcaContentSignerBuilder("SHA384withECDSA").build(caKeyPair.getPrivate());
            X509CertificateHolder holder = builder.build(signer);
            this.caCertificate = new JcaX509CertificateConverter().getCertificate(holder);
            this.caPem = toPem("CERTIFICATE", caCertificate.getEncoded());
        } catch (Exception e) {
            throw new IllegalStateException("Failed to initialize standalone Local Homelab CA", e);
        }
    }

    @Override
    public Mono<ProvisionedCertificate> provisionCertificate(
            String commonName,
            List<String> subjectAltNames,
            Duration validity) {
        return Mono.fromCallable(() -> issueLeafSync(commonName, subjectAltNames, validity));
    }

    @Override
    public Mono<String> caTrustBundlePem() {
        return Mono.just(caPem);
    }

    private ProvisionedCertificate issueLeafSync(
            String commonName,
            List<String> subjectAltNames,
            Duration validity) throws Exception {
        if (commonName == null || commonName.isBlank()) {
            throw new IllegalArgumentException("commonName is required");
        }
        KeyPair leafKp = generateP384KeyPair();
        Instant notBefore = Instant.now(clock).minusSeconds(30);
        Instant notAfter = notBefore.plus(validity == null ? Duration.ofDays(90) : validity);
        BigInteger serial = new BigInteger(128, random).abs().add(BigInteger.ONE);
        String subjectDn = "CN=" + commonName.trim() + ",O=Magrathea Object Storage";

        JcaX509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(
            new X500Name(CA_DN),
            serial,
            Date.from(notBefore),
            Date.from(notAfter),
            new X500Name(subjectDn),
            leafKp.getPublic());
        builder.addExtension(Extension.basicConstraints, true, new BasicConstraints(false));

        if (subjectAltNames != null && !subjectAltNames.isEmpty()) {
            List<GeneralName> names = new ArrayList<>();
            for (String san : subjectAltNames) {
                if (san == null || san.isBlank()) continue;
                String trimmed = san.trim();
                int tag = IPV4_PATTERN.matcher(trimmed).matches()
                    ? GeneralName.iPAddress : GeneralName.dNSName;
                names.add(new GeneralName(tag, trimmed));
            }
            if (!names.isEmpty()) {
                builder.addExtension(
                    Extension.subjectAlternativeName,
                    false,
                    new GeneralNames(names.toArray(GeneralName[]::new)));
            }
        }

        ContentSigner signer = new JcaContentSignerBuilder("SHA384withECDSA").build(caKeyPair.getPrivate());
        X509Certificate leafCert = new JcaX509CertificateConverter().getCertificate(builder.build(signer));
        byte[] der = leafCert.getEncoded();

        // Composite Post-Quantum ML-DSA-65 binding signature over the X.509 DER certificate
        PostQuantumSealReceipt pqcBinding = pqcEngine.seal(
            "pki-x509-composite-binding",
            subjectDn + "#" + serial.toString(16),
            der,
            false);

        return new ProvisionedCertificate(
            subjectDn,
            CA_DN,
            serial.toString(16),
            toPem("CERTIFICATE", der),
            toPemPrivateKey(leafKp.getPrivate()),
            caPem,
            pqcBinding.hybridSignatureAlgorithm(),
            pqcEngine.activeMlDsa65PublicKeySha384Hex(),
            pqcBinding.pqcMlDsaSigB64(),
            notBefore,
            notAfter,
            "local-ca");
    }

    private static KeyPair generateP384KeyPair() throws Exception {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("EC");
        kpg.initialize(new ECGenParameterSpec("secp384r1"));
        return kpg.generateKeyPair();
    }

    private static String toPemPrivateKey(PrivateKey key) {
        return toPem("PRIVATE KEY", key.getEncoded());
    }

    private static String toPem(String type, byte[] der) {
        String b64 = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(der);
        return "-----BEGIN " + type + "-----\n" + b64 + "\n-----END " + type + "-----\n";
    }
}
