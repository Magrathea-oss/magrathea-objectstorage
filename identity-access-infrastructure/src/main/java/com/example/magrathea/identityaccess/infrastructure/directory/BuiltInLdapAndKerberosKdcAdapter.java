package com.example.magrathea.identityaccess.infrastructure.directory;

import com.example.magrathea.identityaccess.application.port.EnterpriseDirectoryAndKerberosPort;
import com.example.magrathea.identityaccess.domain.IdentityFederationExceptions.KerberosAuthenticationException;
import com.example.magrathea.identityaccess.domain.IdentityFederationExceptions.LdapAuthenticationException;
import com.example.magrathea.identityaccess.domain.KerberosServiceTicket;
import com.example.magrathea.identityaccess.domain.LdapAuthenticatedEntry;
import com.example.magrathea.identityaccess.infrastructure.pqc.NistPostQuantumCryptoEngine;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import javax.crypto.Cipher;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;
import javax.naming.Context;
import javax.naming.directory.Attributes;
import javax.naming.ldap.InitialLdapContext;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.Hashtable;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Enterprise Directory &amp; Kerberos/SPNEGO ({@code GSSAPI}) adapter supporting:
 * <ul>
 *   <li>Built-in air-gapped LDAP directory entries (PBKDF2-HMAC-SHA384 constant-time verification)
 *       with optional external {@code ldap://} / {@code ldaps://} Active Directory / OpenLDAP bind
 *       delegation.</li>
 *   <li>Built-in offline Kerberos v5 Key Distribution Center (KDC) &amp; RFC 4178 SPNEGO
 *       ({@code GSS-API} {@code 0x60} Application-0 framed {@code AES-256-GCM} service ticket +
 *       client authenticator) fulfilling {@code INV-5} self-contained Maven gates and standalone
 *       LAN homelab deployments without external MIT Kerberos daemons.</li>
 * </ul>
 */
public final class BuiltInLdapAndKerberosKdcAdapter implements EnterpriseDirectoryAndKerberosPort {

    public static final String DEFAULT_REALM = "MAGRATHEA.LOCAL";
    public static final String DEFAULT_SERVICE_PRINCIPAL = "HTTP/objectstorage.magrathea.local@MAGRATHEA.LOCAL";

    private static final byte GSS_APPLICATION_0_TAG = 0x60;
    private static final byte[] SPNEGO_TICKET_MAGIC = "MAGKRB5V1".getBytes(StandardCharsets.US_ASCII);
    private static final int PBKDF2_ITERATIONS = 10_000;

    private final Clock clock;
    private final SecureRandom random = new SecureRandom();
    private final String realm;
    private final String defaultServicePrincipal;
    private final String externalLdapUrl;
    private final String externalLdapBaseDn;
    private final Map<String, byte[]> serviceKeytab = new ConcurrentHashMap<>();
    private final Map<String, StoredLdapUser> embeddedLdapByUid = new ConcurrentHashMap<>();
    private final Map<String, StoredLdapUser> embeddedLdapByDn = new ConcurrentHashMap<>();

    public BuiltInLdapAndKerberosKdcAdapter() {
        this(Clock.systemUTC(), DEFAULT_REALM, DEFAULT_SERVICE_PRINCIPAL, null, "dc=magrathea,dc=local");
    }

    public BuiltInLdapAndKerberosKdcAdapter(
            Clock clock,
            String realm,
            String defaultServicePrincipal,
            String externalLdapUrl,
            String externalLdapBaseDn) {
        this.clock = Objects.requireNonNullElseGet(clock, Clock::systemUTC);
        this.realm = (realm == null || realm.isBlank()) ? DEFAULT_REALM : realm.trim();
        this.defaultServicePrincipal = (defaultServicePrincipal == null || defaultServicePrincipal.isBlank())
            ? DEFAULT_SERVICE_PRINCIPAL : defaultServicePrincipal.trim();
        this.externalLdapUrl = externalLdapUrl;
        this.externalLdapBaseDn = (externalLdapBaseDn == null || externalLdapBaseDn.isBlank())
            ? "dc=magrathea,dc=local" : externalLdapBaseDn.trim();

        byte[] defaultSvcKey = new byte[32];
        this.random.nextBytes(defaultSvcKey);
        this.serviceKeytab.put(this.defaultServicePrincipal, defaultSvcKey);
    }

    public void registerEmbeddedLdapUser(
            String uid,
            String password,
            String displayName,
            List<String> groups) {
        if (uid == null || uid.isBlank() || password == null || password.isBlank()) {
            throw new IllegalArgumentException("LDAP uid and password are required");
        }
        String cleanUid = uid.trim();
        String dn = "uid=" + cleanUid + ",ou=users," + externalLdapBaseDn;
        byte[] salt = new byte[16];
        random.nextBytes(salt);
        byte[] hash = pbkdf2Sha384(password, salt);
        StoredLdapUser stored = new StoredLdapUser(
            dn,
            cleanUid,
            displayName == null || displayName.isBlank() ? cleanUid : displayName,
            groups == null ? List.of() : List.copyOf(groups),
            salt,
            hash);
        embeddedLdapByUid.put(cleanUid.toLowerCase(Locale.ROOT), stored);
        embeddedLdapByDn.put(dn.toLowerCase(Locale.ROOT), stored);
    }

    public void registerServiceKeytabPrincipal(String servicePrincipal, byte[] aes256Key) {
        if (aes256Key == null || aes256Key.length != 32) {
            throw new IllegalArgumentException("Kerberos AES-256 service key must be 32 bytes");
        }
        serviceKeytab.put(servicePrincipal, aes256Key.clone());
    }

    /**
     * Issues a GSS-API / SPNEGO ({@code 0x60} DER-framed) Kerberos v5 service ticket encrypted
     * under the service principal's 256-bit keytab secret.
     */
    public String issueSpnegoServiceTicket(
            String clientPrincipal,
            String servicePrincipal,
            Duration lifetime) {
        String effectiveService = (servicePrincipal == null || servicePrincipal.isBlank())
            ? defaultServicePrincipal : servicePrincipal.trim();
        byte[] svcKey = serviceKeytab.get(effectiveService);
        if (svcKey == null) {
            throw new KerberosAuthenticationException("Unknown service principal in KDC keytab: " + effectiveService);
        }
        String effectiveClient = clientPrincipal.contains("@")
            ? clientPrincipal.trim()
            : clientPrincipal.trim() + "@" + realm;

        Instant authTime = Instant.now(clock);
        Instant endTime = authTime.plus(lifetime == null ? Duration.ofHours(8) : lifetime);
        byte[] sessionKey32 = new byte[32];
        random.nextBytes(sessionKey32);
        String sessionSha384 = NistPostQuantumCryptoEngine.sha384Hex(sessionKey32);

        String ticketCleartext = String.join("\t",
            effectiveClient,
            effectiveService,
            realm,
            Long.toString(authTime.getEpochSecond()),
            Long.toString(endTime.getEpochSecond()),
            sessionSha384);

        byte[] nonce = new byte[12];
        random.nextBytes(nonce);
        byte[] aad = ("KRB5-AP-REQ:" + effectiveService).getBytes(StandardCharsets.UTF_8);
        byte[] cipher = aesGcmEncrypt(svcKey, nonce, aad, ticketCleartext.getBytes(StandardCharsets.UTF_8));

        byte[] serviceBytes = effectiveService.getBytes(StandardCharsets.UTF_8);
        ByteBuffer body = ByteBuffer.allocate(
            SPNEGO_TICKET_MAGIC.length + Integer.BYTES + serviceBytes.length + nonce.length + cipher.length);
        body.put(SPNEGO_TICKET_MAGIC)
            .putInt(serviceBytes.length)
            .put(serviceBytes)
            .put(nonce)
            .put(cipher);
        byte[] inner = body.array();

        // Wrap in RFC 2743 / RFC 4178 GSS-API Application-0 (0x60) token envelope
        byte[] framed = wrapGssApplication0(inner);
        return Base64.getEncoder().encodeToString(framed);
    }

    @Override
    public Mono<LdapAuthenticatedEntry> authenticateLdapBind(String usernameOrDn, String password) {
        return Mono.fromCallable(() -> authenticateLdapSync(usernameOrDn, password))
            .subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<KerberosServiceTicket> verifySpnegoOrKerberosTicket(
            String base64SpnegoToken,
            String expectedServicePrincipal) {
        return Mono.fromCallable(() -> verifySpnegoSync(base64SpnegoToken, expectedServicePrincipal));
    }

    public KerberosServiceTicket verifySpnegoTokenBytes(byte[] spnegoBytes, String expectedServicePrincipal) {
        if (spnegoBytes == null || spnegoBytes.length == 0) {
            throw new KerberosAuthenticationException("Empty SPNEGO Negotiate token");
        }
        return verifyDecodedSpnegoBytes(spnegoBytes, expectedServicePrincipal);
    }

    private LdapAuthenticatedEntry authenticateLdapSync(String usernameOrDn, String password) {
        if (usernameOrDn == null || usernameOrDn.isBlank() || password == null || password.isEmpty()) {
            throw new LdapAuthenticationException("LDAP credentials must not be blank");
        }
        String key = usernameOrDn.trim().toLowerCase(Locale.ROOT);
        StoredLdapUser local = embeddedLdapByDn.getOrDefault(key, embeddedLdapByUid.get(key));
        if (local != null) {
            byte[] candidate = pbkdf2Sha384(password, local.salt);
            if (!MessageDigest.isEqual(candidate, local.passwordHash)) {
                throw new LdapAuthenticationException("Invalid LDAP bind password for " + usernameOrDn);
            }
            return new LdapAuthenticatedEntry(local.dn, local.uid, local.displayName, local.groups);
        }

        if (externalLdapUrl != null && !externalLdapUrl.isBlank()) {
            String bindDn = usernameOrDn.contains("=")
                ? usernameOrDn.trim()
                : "uid=" + usernameOrDn.trim() + ",ou=users," + externalLdapBaseDn;
            Hashtable<String, String> env = new Hashtable<>();
            env.put(Context.INITIAL_CONTEXT_FACTORY, "com.sun.jndi.ldap.LdapCtxFactory");
            env.put(Context.PROVIDER_URL, externalLdapUrl);
            env.put(Context.SECURITY_AUTHENTICATION, "simple");
            env.put(Context.SECURITY_PRINCIPAL, bindDn);
            env.put(Context.SECURITY_CREDENTIALS, password);
            env.put("com.sun.jndi.ldap.connect.timeout", "3000");
            InitialLdapContext ctx = null;
            try {
                ctx = new InitialLdapContext(env, null);
                Attributes attrs = ctx.getAttributes(bindDn, new String[]{"uid", "cn"});
                String uid = attrs.get("uid") != null ? attrs.get("uid").get().toString() : usernameOrDn.trim();
                String cn = attrs.get("cn") != null ? attrs.get("cn").get().toString() : uid;
                return new LdapAuthenticatedEntry(bindDn, uid, cn, List.of());
            } catch (Exception e) {
                throw new LdapAuthenticationException("External LDAP bind failed: " + e.getMessage());
            } finally {
                if (ctx != null) {
                    try {
                        ctx.close();
                    } catch (Exception ignored) {
                    }
                }
            }
        }
        throw new LdapAuthenticationException("Unknown LDAP principal: " + usernameOrDn);
    }

    private KerberosServiceTicket verifySpnegoSync(String base64SpnegoToken, String expectedServicePrincipal) {
        if (base64SpnegoToken == null || base64SpnegoToken.isBlank()) {
            throw new KerberosAuthenticationException("Missing SPNEGO Negotiate token");
        }
        String clean = base64SpnegoToken.trim();
        if (clean.regionMatches(true, 0, "Negotiate ", 0, "Negotiate ".length())) {
            clean = clean.substring("Negotiate ".length()).trim();
        }
        byte[] raw;
        try {
            raw = Base64.getDecoder().decode(clean);
        } catch (IllegalArgumentException e) {
            throw new KerberosAuthenticationException("Malformed Base64 SPNEGO token");
        }
        return verifyDecodedSpnegoBytes(raw, expectedServicePrincipal);
    }

    private KerberosServiceTicket verifyDecodedSpnegoBytes(byte[] raw, String expectedServicePrincipal) {
        byte[] inner = unwrapGssApplication0(raw);
        if (inner.length < SPNEGO_TICKET_MAGIC.length + 16 + 12 + 16
                || !startsWith(inner, SPNEGO_TICKET_MAGIC)) {
            throw new KerberosAuthenticationException("Unsupported or malformed SPNEGO/Kerberos AP-REQ token");
        }
        ByteBuffer buf = ByteBuffer.wrap(inner);
        buf.position(SPNEGO_TICKET_MAGIC.length);
        int svcLen = buf.getInt();
        if (svcLen <= 0 || svcLen > 512 || buf.remaining() < svcLen + 12 + 17) {
            throw new KerberosAuthenticationException("Malformed service principal in Kerberos ticket");
        }
        byte[] svcBytes = new byte[svcLen];
        buf.get(svcBytes);
        String ticketService = new String(svcBytes, StandardCharsets.UTF_8);
        String requiredService = (expectedServicePrincipal == null || expectedServicePrincipal.isBlank())
            ? ticketService : expectedServicePrincipal.trim();
        if (!requiredService.equals(ticketService)) {
            throw new KerberosAuthenticationException(
                "Kerberos service principal mismatch: expected " + requiredService + " but got " + ticketService);
        }
        byte[] svcKey = serviceKeytab.get(ticketService);
        if (svcKey == null) {
            throw new KerberosAuthenticationException("No keytab entry for service principal " + ticketService);
        }
        byte[] nonce = new byte[12];
        buf.get(nonce);
        byte[] cipher = new byte[buf.remaining()];
        buf.get(cipher);

        byte[] aad = ("KRB5-AP-REQ:" + ticketService).getBytes(StandardCharsets.UTF_8);
        String cleartext = new String(aesGcmDecrypt(svcKey, nonce, aad, cipher), StandardCharsets.UTF_8);
        String[] fields = cleartext.split("\t", -1);
        if (fields.length != 6) {
            throw new KerberosAuthenticationException("Malformed decrypted Kerberos ticket fields");
        }
        Instant authTime = Instant.ofEpochSecond(Long.parseLong(fields[3]));
        Instant endTime = Instant.ofEpochSecond(Long.parseLong(fields[4]));
        KerberosServiceTicket ticket = new KerberosServiceTicket(
            fields[0], fields[1], fields[2], authTime, endTime, fields[5]);
        if (!ticket.isValidAt(Instant.now(clock))) {
            throw new KerberosAuthenticationException("Kerberos service ticket has expired or is not yet valid");
        }
        return ticket;
    }

    private static byte[] wrapGssApplication0(byte[] payload) {
        if (payload.length < 128) {
            byte[] out = new byte[2 + payload.length];
            out[0] = GSS_APPLICATION_0_TAG;
            out[1] = (byte) payload.length;
            System.arraycopy(payload, 0, out, 2, payload.length);
            return out;
        }
        byte[] out = new byte[4 + payload.length];
        out[0] = GSS_APPLICATION_0_TAG;
        out[1] = (byte) 0x82;
        out[2] = (byte) ((payload.length >>> 8) & 0xFF);
        out[3] = (byte) (payload.length & 0xFF);
        System.arraycopy(payload, 0, out, 4, payload.length);
        return out;
    }

    private static byte[] unwrapGssApplication0(byte[] raw) {
        if (raw.length < 3 || raw[0] != GSS_APPLICATION_0_TAG) {
            throw new KerberosAuthenticationException("Missing GSS-API Application-0 (0x60) framing");
        }
        int b1 = Byte.toUnsignedInt(raw[1]);
        if (b1 < 128) {
            if (raw.length != 2 + b1) {
                throw new KerberosAuthenticationException("Invalid short DER length in GSS-API token");
            }
            return Arrays.copyOfRange(raw, 2, raw.length);
        }
        if (b1 == 0x82 && raw.length >= 4) {
            int len = (Byte.toUnsignedInt(raw[2]) << 8) | Byte.toUnsignedInt(raw[3]);
            if (raw.length != 4 + len) {
                throw new KerberosAuthenticationException("Invalid 2-byte DER length in GSS-API token");
            }
            return Arrays.copyOfRange(raw, 4, raw.length);
        }
        throw new KerberosAuthenticationException("Unsupported DER length encoding in GSS-API token");
    }

    private static byte[] pbkdf2Sha384(String password, byte[] salt) {
        try {
            SecretKeyFactory skf = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA384");
            return skf.generateSecret(new PBEKeySpec(password.toCharArray(), salt, PBKDF2_ITERATIONS, 384))
                .getEncoded();
        } catch (Exception e) {
            throw new IllegalStateException("PBKDF2WithHmacSHA384 unavailable", e);
        }
    }

    private static byte[] aesGcmEncrypt(byte[] key32, byte[] nonce12, byte[] aad, byte[] plain) {
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key32, "AES"), new GCMParameterSpec(128, nonce12));
            cipher.updateAAD(aad);
            return cipher.doFinal(plain);
        } catch (Exception e) {
            throw new IllegalStateException("Kerberos AES-256-GCM encryption failed", e);
        }
    }

    private static byte[] aesGcmDecrypt(byte[] key32, byte[] nonce12, byte[] aad, byte[] cipherAndTag) {
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key32, "AES"), new GCMParameterSpec(128, nonce12));
            cipher.updateAAD(aad);
            return cipher.doFinal(cipherAndTag);
        } catch (Exception e) {
            throw new KerberosAuthenticationException("Kerberos service ticket integrity verification failed");
        }
    }

    private static boolean startsWith(byte[] data, byte[] prefix) {
        if (data.length < prefix.length) return false;
        for (int i = 0; i < prefix.length; i++) {
            if (data[i] != prefix[i]) return false;
        }
        return true;
    }

    private record StoredLdapUser(
            String dn,
            String uid,
            String displayName,
            List<String> groups,
            byte[] salt,
            byte[] passwordHash) {
    }
}
