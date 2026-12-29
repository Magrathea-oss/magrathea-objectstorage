package com.example.magrathea.timemachine;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Pure-Java cryptographic and SPNEGO/NTLMv2 wire support for the Apple Time Machine SMB2/SMB3
 * inbound adapter ({@code [MS-NLMP]}, {@code [MS-SMB2]} &sect;3.1.4.2, NIST SP 800-108, RFC 4493).
 */
final class TimeMachineCryptoSupport {

    static final int DIALECT_SMB_2_0_2 = 0x0202;
    static final int DIALECT_SMB_2_1 = 0x0210;
    static final int DIALECT_SMB_3_0 = 0x0300;
    static final int DIALECT_SMB_3_0_2 = 0x0302;
    static final int DIALECT_SMB_3_1_1 = 0x0311;

    private static final byte[] NTLMSSP_SIG = "NTLMSSP\0".getBytes(StandardCharsets.US_ASCII);
    private static final int NTLMSSP_NEGOTIATE_UNICODE = 0x00000001;
    private static final int NTLMSSP_REQUEST_TARGET = 0x00000004;
    private static final int NTLMSSP_NEGOTIATE_SIGN = 0x00000010;
    private static final int NTLMSSP_NEGOTIATE_NTLM = 0x00000200;
    private static final int NTLMSSP_NEGOTIATE_ALWAYS_SIGN = 0x00008000;
    private static final int NTLMSSP_TARGET_TYPE_SERVER = 0x00020000;
    private static final int NTLMSSP_NEGOTIATE_EXTENDED_SESSIONSECURITY = 0x00080000;
    private static final int NTLMSSP_NEGOTIATE_TARGET_INFO = 0x00800000;
    private static final int NTLMSSP_NEGOTIATE_VERSION = 0x02000000;
    private static final int NTLMSSP_NEGOTIATE_128 = 0x20000000;
    private static final int NTLMSSP_NEGOTIATE_KEY_EXCH = 0x40000000;
    private static final int NTLMSSP_NEGOTIATE_56 = 0x80000000;

    // OID 1.3.6.1.5.5.2 (SPNEGO)
    private static final byte[] OID_SPNEGO = {0x06, 0x06, 0x2b, 0x06, 0x01, 0x05, 0x05, 0x02};
    // OID 1.3.6.1.4.1.311.2.2.10 (NTLMSSP)
    private static final byte[] OID_NTLMSSP = {
        0x06, 0x0a, 0x2b, 0x06, 0x01, 0x04, 0x01, (byte) 0x82, 0x37, 0x02, 0x02, 0x0a
    };

    private static final SecureRandom RANDOM = new SecureRandom();

    private TimeMachineCryptoSupport() {}

    static byte[] randomBytes(int len) {
        byte[] b = new byte[len];
        RANDOM.nextBytes(b);
        return b;
    }

    static byte[] sha512Chain(byte[] prev64, byte[] pduBytes) {
        try {
            MessageDigest sha512 = MessageDigest.getInstance("SHA-512");
            sha512.update(prev64);
            sha512.update(pduBytes);
            return sha512.digest();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("SHA-512 unavailable", e);
        }
    }

    static byte[] randomChallenge8() {
        byte[] ch = new byte[8];
        RANDOM.nextBytes(ch);
        return ch;
    }

    /** Builds SPNEGO NegTokenInit advertising NTLMSSP for SMB2 NEGOTIATE response. */
    static byte[] buildNegotiateSpnegoToken() {
        byte[] mechTypeSeq = derWrap(0x30, OID_NTLMSSP);
        byte[] mechTypesTag = derWrap(0xA0, mechTypeSeq);
        byte[] negTokenInitSeq = derWrap(0x30, mechTypesTag);
        byte[] negTokenInit = derWrap(0xA0, negTokenInitSeq);
        byte[] appPayload = concat(OID_SPNEGO, negTokenInit);
        return derWrap(0x60, appPayload);
    }

    /** Wraps an NTLMSSP Type 2 Challenge in SPNEGO NegTokenResp (accept-incomplete = 1). */
    static byte[] buildChallengeSpnegoResponse(byte[] ntlmType2) {
        byte[] negState = derWrap(0xA0, new byte[]{0x0A, 0x01, 0x01});
        byte[] supportedMech = derWrap(0xA1, OID_NTLMSSP);
        byte[] responseToken = derWrap(0xA2, derWrap(0x04, ntlmType2));
        byte[] seq = derWrap(0x30, concat(negState, supportedMech, responseToken));
        return derWrap(0xA1, seq);
    }

    /** Builds SPNEGO NegTokenResp (accept-completed = 0) for final SESSION_SETUP response. */
    static byte[] buildAcceptCompletedSpnegoResponse() {
        byte[] negState = derWrap(0xA0, new byte[]{0x0A, 0x01, 0x00});
        return derWrap(0xA1, derWrap(0x30, negState));
    }

    /** Locates the embedded {@code NTLMSSP\0} token inside a raw or SPNEGO-wrapped security blob. */
    static byte[] extractNtlmsspToken(byte[] securityBlob) {
        if (securityBlob == null || securityBlob.length < 12) {
            return null;
        }
        outer:
        for (int i = 0; i <= securityBlob.length - NTLMSSP_SIG.length; i++) {
            for (int j = 0; j < NTLMSSP_SIG.length; j++) {
                if (securityBlob[i + j] != NTLMSSP_SIG[j]) {
                    continue outer;
                }
            }
            return Arrays.copyOfRange(securityBlob, i, securityBlob.length);
        }
        return null;
    }

    static int ntlmMessageType(byte[] ntlmToken) {
        if (ntlmToken == null || ntlmToken.length < 12) {
            return -1;
        }
        return ByteBuffer.wrap(ntlmToken, 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
    }

    /** Builds NTLMSSP Type 2 Challenge PDU. */
    static byte[] buildNtlmType2Challenge(byte[] type1Token, byte[] serverChallenge8, String serverName, long fileTimeNow) {
        int clientFlags = type1Token.length >= 16
                ? ByteBuffer.wrap(type1Token, 12, 4).order(ByteOrder.LITTLE_ENDIAN).getInt()
                : (NTLMSSP_NEGOTIATE_UNICODE | NTLMSSP_NEGOTIATE_NTLM | NTLMSSP_NEGOTIATE_EXTENDED_SESSIONSECURITY);

        int flags = NTLMSSP_NEGOTIATE_UNICODE
                | NTLMSSP_REQUEST_TARGET
                | NTLMSSP_NEGOTIATE_NTLM
                | NTLMSSP_NEGOTIATE_ALWAYS_SIGN
                | NTLMSSP_TARGET_TYPE_SERVER
                | NTLMSSP_NEGOTIATE_EXTENDED_SESSIONSECURITY
                | NTLMSSP_NEGOTIATE_TARGET_INFO
                | NTLMSSP_NEGOTIATE_VERSION
                | NTLMSSP_NEGOTIATE_128
                | NTLMSSP_NEGOTIATE_56;
        if ((clientFlags & NTLMSSP_NEGOTIATE_SIGN) != 0) {
            flags |= NTLMSSP_NEGOTIATE_SIGN;
        }
        if ((clientFlags & NTLMSSP_NEGOTIATE_KEY_EXCH) != 0) {
            flags |= NTLMSSP_NEGOTIATE_KEY_EXCH;
        }

        byte[] targetName = "MAGRATHEA".getBytes(StandardCharsets.UTF_16LE);
        byte[] targetInfo = buildTargetInfo(serverName, fileTimeNow);

        int headerLen = 56;
        int targetNameOff = headerLen;
        int targetInfoOff = targetNameOff + targetName.length;
        ByteBuffer buf = ByteBuffer.allocate(targetInfoOff + targetInfo.length).order(ByteOrder.LITTLE_ENDIAN);
        buf.put(NTLMSSP_SIG);
        buf.putInt(2); // Type 2
        buf.putShort((short) targetName.length);
        buf.putShort((short) targetName.length);
        buf.putInt(targetNameOff);
        buf.putInt(flags);
        buf.put(serverChallenge8, 0, 8);
        buf.putLong(0L); // Reserved
        buf.putShort((short) targetInfo.length);
        buf.putShort((short) targetInfo.length);
        buf.putInt(targetInfoOff);
        // Windows Server 2008 R2 / NTLM rev 15 version bytes
        buf.put(new byte[]{0x06, 0x01, (byte) 0xb1, 0x1d, 0x00, 0x00, 0x00, 0x0f});
        buf.put(targetName);
        buf.put(targetInfo);
        return buf.array();
    }

    private static byte[] buildTargetInfo(String serverName, long fileTime) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(160);
        writeAvPair(out, 0x0002, "MAGRATHEA".getBytes(StandardCharsets.UTF_16LE)); // MsvAvNbDomainName
        writeAvPair(out, 0x0001, serverName.toUpperCase(Locale.ROOT).getBytes(StandardCharsets.UTF_16LE)); // MsvAvNbComputerName
        writeAvPair(out, 0x0004, "magrathea.local".getBytes(StandardCharsets.UTF_16LE)); // MsvAvDnsDomainName
        writeAvPair(out, 0x0003, (serverName.toLowerCase(Locale.ROOT) + ".magrathea.local")
                .getBytes(StandardCharsets.UTF_16LE)); // MsvAvDnsComputerName
        ByteBuffer ts = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(fileTime);
        writeAvPair(out, 0x0007, ts.array()); // MsvAvTimestamp
        writeAvPair(out, 0x0000, new byte[0]); // MsvAvEOL
        return out.toByteArray();
    }

    private static void writeAvPair(ByteArrayOutputStream out, int avId, byte[] val) {
        out.write(avId & 0xff);
        out.write((avId >>> 8) & 0xff);
        out.write(val.length & 0xff);
        out.write((val.length >>> 8) & 0xff);
        out.writeBytes(val);
    }

    record NtlmType3Parsed(
            String userName,
            String domainName,
            byte[] ntChallengeResponse,
            byte[] encryptedRandomSessionKey,
            int negotiateFlags) {}

    static NtlmType3Parsed parseNtlmType3(byte[] token) {
        if (token == null || token.length < 64) {
            return null;
        }
        ByteBuffer bb = ByteBuffer.wrap(token).order(ByteOrder.LITTLE_ENDIAN);
        byte[] ntResp = readSecBuf(token, bb, 20);
        byte[] domBytes = readSecBuf(token, bb, 28);
        byte[] usrBytes = readSecBuf(token, bb, 36);
        int flags = token.length >= 64 ? bb.getInt(60) : NTLMSSP_NEGOTIATE_UNICODE;
        byte[] encSessKey = token.length >= 60 ? readSecBuf(token, bb, 52) : new byte[0];
        boolean unicode = (flags & NTLMSSP_NEGOTIATE_UNICODE) != 0;
        String user = new String(usrBytes, unicode ? StandardCharsets.UTF_16LE : StandardCharsets.UTF_8);
        String domain = new String(domBytes, unicode ? StandardCharsets.UTF_16LE : StandardCharsets.UTF_8);
        return new NtlmType3Parsed(user, domain, ntResp, encSessKey, flags);
    }

    private static byte[] readSecBuf(byte[] token, ByteBuffer bb, int fieldOffset) {
        int len = bb.getShort(fieldOffset) & 0xffff;
        int off = bb.getInt(fieldOffset + 4);
        if (len == 0 || off < 0 || off + len > token.length) {
            return new byte[0];
        }
        return Arrays.copyOfRange(token, off, off + len);
    }

    /** Extracts the 16-byte MD4(UTF-16LE(secret)) NT hash from {@code {s3-nt-sha256}<ntHex>:<shaHex>}. */
    static byte[] extractNtHashFromEncoded(String encodedPasswordHash) {
        if (encodedPasswordHash == null || !encodedPasswordHash.startsWith("{s3-nt-sha256}")) {
            return null;
        }
        String rest = encodedPasswordHash.substring("{s3-nt-sha256}".length());
        int colon = rest.indexOf(':');
        if (colon != 32) {
            return null;
        }
        return HexFormat.of().parseHex(rest.substring(0, 32));
    }

    /**
     * Verifies NTLMv2 {@code NTProofStr} and returns the 16-byte SMB2/SMB3 signing key,
     * or {@code null} on authentication failure.
     */
    static byte[] verifyNtlmv2AndDeriveSigningKey(
            NtlmType3Parsed type3,
            byte[] ntHash16,
            byte[] serverChallenge8,
            int negotiatedDialect,
            byte[] preauthIntegrityHash64) {
        if (type3 == null || ntHash16 == null || ntHash16.length != 16
                || type3.ntChallengeResponse().length < 24) {
            return null;
        }
        byte[] ntProof = Arrays.copyOfRange(type3.ntChallengeResponse(), 0, 16);
        byte[] clientBlob = Arrays.copyOfRange(
                type3.ntChallengeResponse(), 16, type3.ntChallengeResponse().length);
        byte[] challengeAndBlob = concat(serverChallenge8, clientBlob);

        List<String> candidateDomains = type3.domainName().isEmpty()
                ? List.of("")
                : List.of(type3.domainName(), "", type3.domainName().toUpperCase(Locale.ROOT));

        byte[] matchedResponseKeyNt = null;
        for (String dom : candidateDomains) {
            byte[] userDomUtf16 = (type3.userName().toUpperCase(Locale.ROOT) + dom)
                    .getBytes(StandardCharsets.UTF_16LE);
            byte[] responseKeyNt = hmacMd5(ntHash16, userDomUtf16);
            byte[] expectedProof = hmacMd5(responseKeyNt, challengeAndBlob);
            if (MessageDigest.isEqual(ntProof, expectedProof)) {
                matchedResponseKeyNt = responseKeyNt;
                break;
            }
        }
        if (matchedResponseKeyNt == null) {
            return null;
        }

        byte[] sessionBaseKey = hmacMd5(matchedResponseKeyNt, ntProof);
        byte[] exportedSessionKey;
        if ((type3.negotiateFlags() & NTLMSSP_NEGOTIATE_KEY_EXCH) != 0
                && type3.encryptedRandomSessionKey().length == 16) {
            exportedSessionKey = rc4(sessionBaseKey, type3.encryptedRandomSessionKey());
        } else {
            exportedSessionKey = sessionBaseKey;
        }

        return deriveSmbSigningKey(exportedSessionKey, negotiatedDialect, preauthIntegrityHash64);
    }

    static byte[] deriveSmbSigningKey(byte[] exportedSessionKey16, int dialect, byte[] preauthIntegrityHash64) {
        if (dialect == DIALECT_SMB_3_1_1) {
            byte[] label = "SMBSigningKey\0".getBytes(StandardCharsets.US_ASCII);
            byte[] context = Objects.requireNonNull(preauthIntegrityHash64, "SMB 3.1.1 requires 64-byte preauth hash");
            ByteBuffer kdfInput = ByteBuffer.allocate(4 + label.length + 1 + context.length + 4)
                    .order(ByteOrder.BIG_ENDIAN);
            kdfInput.putInt(1);
            kdfInput.put(label);
            kdfInput.put((byte) 0x00);
            kdfInput.put(context);
            kdfInput.putInt(128);
            return Arrays.copyOf(hmacSha256(exportedSessionKey16, kdfInput.array()), 16);
        }
        if (dialect == DIALECT_SMB_3_0 || dialect == DIALECT_SMB_3_0_2) {
            // NIST SP 800-108 Counter Mode HMAC-SHA256 ([MS-SMB2] 3.1.4.2):
            // [0,0,0,1] || "SMB2AESCMAC\0" || [0] || "SmbSign\0" || [0,0,0,0x80]
            byte[] label = "SMB2AESCMAC\0".getBytes(StandardCharsets.US_ASCII);
            byte[] context = "SmbSign\0".getBytes(StandardCharsets.US_ASCII);
            ByteBuffer kdfInput = ByteBuffer.allocate(4 + label.length + 1 + context.length + 4)
                    .order(ByteOrder.BIG_ENDIAN);
            kdfInput.putInt(1);
            kdfInput.put(label);
            kdfInput.put((byte) 0x00);
            kdfInput.put(context);
            kdfInput.putInt(128);
            byte[] full = hmacSha256(exportedSessionKey16, kdfInput.array());
            return Arrays.copyOf(full, 16);
        }
        return Arrays.copyOf(exportedSessionKey16, 16);
    }

    /** Computes and writes the 16-byte SMB2/SMB3 signature into {@code pdu[pduOffset+48 .. pduOffset+63]}. */
    static void signSmb2PduInPlace(byte[] pdu, int pduOffset, int pduLength, byte[] signingKey16, int dialect) {
        if (signingKey16 == null || pduLength < 64) {
            return;
        }
        // Set SMB2_FLAGS_SIGNED (0x00000008) in Flags at header offset +16
        int flags = ByteBuffer.wrap(pdu, pduOffset + 16, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        flags |= 0x00000008;
        ByteBuffer.wrap(pdu, pduOffset + 16, 4).order(ByteOrder.LITTLE_ENDIAN).putInt(flags);
        // Zero signature field [48..64)
        Arrays.fill(pdu, pduOffset + 48, pduOffset + 64, (byte) 0);

        byte[] slice = Arrays.copyOfRange(pdu, pduOffset, pduOffset + pduLength);
        byte[] sig16;
        if (dialect == DIALECT_SMB_3_0 || dialect == DIALECT_SMB_3_0_2 || dialect == DIALECT_SMB_3_1_1) {
            sig16 = aes128Cmac(signingKey16, slice);
        } else {
            sig16 = Arrays.copyOf(hmacSha256(signingKey16, slice), 16);
        }
        System.arraycopy(sig16, 0, pdu, pduOffset + 48, 16);
    }

    /** RFC 4493 AES-128-CMAC for SMB 3.0 / 3.0.2 packet signing. */
    static byte[] aes128Cmac(byte[] key16, byte[] message) {
        try {
            Cipher aes = Cipher.getInstance("AES/ECB/NoPadding");
            aes.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key16, "AES"));
            byte[] l = aes.doFinal(new byte[16]);
            byte[] k1 = dbl128(l);
            byte[] k2 = dbl128(k1);

            int n = message.length == 0 ? 1 : (message.length + 15) / 16;
            boolean complete = message.length > 0 && (message.length % 16 == 0);

            byte[] mLast = new byte[16];
            int lastOff = (n - 1) * 16;
            if (complete) {
                for (int i = 0; i < 16; i++) {
                    mLast[i] = (byte) (message[lastOff + i] ^ k1[i]);
                }
            } else {
                int rem = message.length - lastOff;
                for (int i = 0; i < 16; i++) {
                    byte padded = i < rem ? message[lastOff + i] : (i == rem ? (byte) 0x80 : 0x00);
                    mLast[i] = (byte) (padded ^ k2[i]);
                }
            }

            byte[] x = new byte[16];
            byte[] y = new byte[16];
            for (int blk = 0; blk < n - 1; blk++) {
                int off = blk * 16;
                for (int i = 0; i < 16; i++) {
                    y[i] = (byte) (x[i] ^ message[off + i]);
                }
                x = aes.doFinal(y);
            }
            for (int i = 0; i < 16; i++) {
                y[i] = (byte) (x[i] ^ mLast[i]);
            }
            return aes.doFinal(y);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("AES-128-CMAC failed", e);
        }
    }

    private static byte[] dbl128(byte[] block16) {
        byte[] out = new byte[16];
        int carry = 0;
        for (int i = 15; i >= 0; i--) {
            int b = block16[i] & 0xff;
            out[i] = (byte) ((b << 1) | carry);
            carry = (b >>> 7) & 1;
        }
        if (carry != 0) {
            out[15] ^= (byte) 0x87;
        }
        return out;
    }

    private static byte[] rc4(byte[] key, byte[] data) {
        int[] s = new int[256];
        for (int i = 0; i < 256; i++) {
            s[i] = i;
        }
        int j = 0;
        for (int i = 0; i < 256; i++) {
            j = (j + s[i] + (key[i % key.length] & 0xff)) & 0xff;
            int tmp = s[i];
            s[i] = s[j];
            s[j] = tmp;
        }
        byte[] out = new byte[data.length];
        int i = 0;
        j = 0;
        for (int k = 0; k < data.length; k++) {
            i = (i + 1) & 0xff;
            j = (j + s[i]) & 0xff;
            int tmp = s[i];
            s[i] = s[j];
            s[j] = tmp;
            int ks = s[(s[i] + s[j]) & 0xff];
            out[k] = (byte) (data[k] ^ ks);
        }
        return out;
    }

    private static byte[] hmacMd5(byte[] key, byte[] data) {
        return hmac("HmacMD5", key, data);
    }

    private static byte[] hmacSha256(byte[] key, byte[] data) {
        return hmac("HmacSHA256", key, data);
    }

    private static byte[] hmac(String alg, byte[] key, byte[] data) {
        try {
            Mac mac = Mac.getInstance(alg);
            mac.init(new SecretKeySpec(key, alg));
            return mac.doFinal(data);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(alg + " failed", e);
        }
    }

    private static byte[] derWrap(int tag, byte[] content) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(content.length + 6);
        out.write(tag);
        int len = content.length;
        if (len < 128) {
            out.write(len);
        } else if (len < 256) {
            out.write(0x81);
            out.write(len);
        } else {
            out.write(0x82);
            out.write((len >>> 8) & 0xff);
            out.write(len & 0xff);
        }
        out.writeBytes(content);
        return out.toByteArray();
    }

    private static byte[] concat(byte[]... parts) {
        int total = 0;
        for (byte[] p : parts) {
            total += p.length;
        }
        byte[] out = new byte[total];
        int pos = 0;
        for (byte[] p : parts) {
            System.arraycopy(p, 0, out, pos, p.length);
            pos += p.length;
        }
        return out;
    }
}
