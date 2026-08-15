package com.example.magrathea.storageengine.application.pipeline;

import org.springframework.core.io.buffer.DataBuffer;
import reactor.core.publisher.Flux;

/**
 * Application port for the inverse DECOMPRESS read stage.
 *
 * Consumes a self-describing framed compressed stream (produced by the forward
 * COMPRESS step) and emits the decoded plaintext stream. The implementation must
 * enforce the committed logical length, the per-frame decoded limit, and the
 * configured maximum expansion bound. It never aggregates the whole object and
 * never allocates from an attacker-controlled unbounded length.
 *
 * Reads are driven by the committed manifest (which records COMPRESS enabled and
 * the boundary checksums) and the self-describing frame headers; they never
 * rediscover the codec from the current policy catalog.
 */
public interface CompressionDecoderPort {

    /**
     * Decodes one framed compressed stream.
     *
     * @param framed               the framed compressed byte stream
     * @param committedLogicalLength the committed plaintext logical length to enforce
     * @param maxExpansionBytes    the configured maximum expansion bound to enforce
     * @param frameDecodedLimit    the committed per-frame decoded limit to enforce
     * @return the decoded plaintext stream
     */
    Flux<DataBuffer> decode(
            Flux<DataBuffer> framed,
            long committedLogicalLength,
            long maxExpansionBytes,
            long frameDecodedLimit);
}
