package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.application.port.KeyProvider;
import com.example.magrathea.storageengine.application.port.ResolvedKey;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

/**
 * Filesystem-backed {@link KeyProvider} for storage-policy CRYPT (ADR 0095 §5).
 *
 * <p>Reads non-secret key identities/generations and their AES-256 key material from a
 * properties file. Each entry is {@code crypt.key.<keyId>.gen.<generation>=base64-of-32-bytes}.
 * The provider retains every configured generation as decrypt-capable so committed ciphertext
 * can be decrypted historically; {@code resolveCurrent} returns the highest generation for a
 * key id. Only the non-secret key identity/generation is ever exposed to manifests, logs,
 * metrics, test packets, or filenames — the key material bytes never leave this adapter.</p>
 */
public class AesGcmKeyProvider implements KeyProvider {

    private final Map<String, Map<Integer, byte[]>> keysByGeneration;

    public AesGcmKeyProvider(Path keyFile) {
        this(loadKeyFile(keyFile));
    }

    public AesGcmKeyProvider(Map<String, Map<Integer, byte[]>> keysByGeneration) {
        this.keysByGeneration = java.util.Map.copyOf(
                java.util.Objects.requireNonNull(keysByGeneration, "keysByGeneration must not be null"));
    }

    private static Map<String, Map<Integer, byte[]>> loadKeyFile(Path keyFile) {
        Properties properties = new Properties();
        try {
            String content = Files.readString(keyFile, StandardCharsets.UTF_8);
            properties.load(new StringReader(content));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read CRYPT key provider file: " + keyFile, e);
        }
        Map<String, Map<Integer, byte[]>> keys = new HashMap<>();
        for (String name : properties.stringPropertyNames()) {
            if (!name.startsWith("crypt.key.")) {
                continue;
            }
            String rest = name.substring("crypt.key.".length());
            int genDot = rest.lastIndexOf(".gen.");
            if (genDot < 0) {
                throw new IllegalArgumentException("Malformed CRYPT key property: " + name);
            }
            String keyId = rest.substring(0, genDot);
            int generation = Integer.parseInt(rest.substring(genDot + ".gen.".length()));
            byte[] keyBytes = Base64.getDecoder().decode(properties.getProperty(name).trim());
            if (keyBytes.length != 32) {
                throw new IllegalArgumentException(
                        "AES-256 CRYPT key requires 32 bytes: " + name + " got " + keyBytes.length);
            }
            keys.computeIfAbsent(keyId, ignored -> new HashMap<>())
                    .put(generation, keyBytes);
        }
        Map<String, Map<Integer, byte[]>> result = new HashMap<>();
        for (Map.Entry<String, Map<Integer, byte[]>> entry : keys.entrySet()) {
            result.put(entry.getKey(), java.util.Map.copyOf(entry.getValue()));
        }
        return result;
    }

    @Override
    public ResolvedKey resolveCurrent(String keyId) {
        Map<Integer, byte[]> generations = keysByGeneration.get(keyId);
        if (generations == null || generations.isEmpty()) {
            throw new IllegalArgumentException("Unknown CRYPT key id: " + keyId);
        }
        int generation = generations.keySet().stream()
                .mapToInt(Integer::intValue)
                .max()
                .orElseThrow(() -> new IllegalArgumentException(
                        "CRYPT key id has no generation: " + keyId));
        return ResolvedKey.of(keyId, generation, generations.get(generation));
    }

    @Override
    public Optional<ResolvedKey> resolve(String keyId, int generation) {
        Map<Integer, byte[]> generations = keysByGeneration.get(keyId);
        if (generations == null) {
            return Optional.empty();
        }
        byte[] keyBytes = generations.get(generation);
        if (keyBytes == null) {
            return Optional.empty();
        }
        return Optional.of(ResolvedKey.of(keyId, generation, keyBytes));
    }
}
