package com.example.magrathea.cluster.protocol.v2;

import com.google.protobuf.ByteString;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Deterministic canonical byte forms of the version-2 cluster multipart
 * expiry protocol (ADR 0107).
 *
 * <p>Proto3 serialization of a fixed field set is deterministic for
 * identically constructed messages; neither message below contains maps,
 * repeated fields, or variable-length framing, so the message byte form is
 * the canonical signed payload and the policy digest input.</p>
 */
public final class MultipartExpiryProtocolV2 {

    public static final int CHALLENGE_VERSION = 2;

    private MultipartExpiryProtocolV2() {
    }

    /** SHA-256 over the canonical policy serialization with the digest cleared. */
    public static byte[] policyDigest(int policyVersion, long idleAgeSeconds) {
        return sha256(policyMessage(policyVersion, idleAgeSeconds, new byte[0]));
    }

    /** Deterministic serialization of the committed policy message. */
    public static byte[] policyMessage(
            int policyVersion, long idleAgeSeconds, byte[] digest) {
        return MultipartExpiryPolicy.newBuilder()
                .setPolicyVersion(policyVersion)
                .setIdleAgeSeconds(idleAgeSeconds)
                .setDigest(ByteString.copyFrom(digest))
                .build()
                .toByteArray();
    }

    /** Canonical signed payload for one signer and observation instant. */
    public static byte[] challengePayload(MultipartExpiryChallengeV2 challenge) {
        return challenge.toByteArray();
    }

    private static byte[] sha256(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is mandatory on the JRE", e);
        }
    }
}
