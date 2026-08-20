package com.example.magrathea.storageengine.application.pipeline;

import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import org.springframework.core.io.buffer.DataBuffer;
import reactor.core.publisher.Flux;

/**
 * Application port for the inverse DECRYPT read stage (ADR 0095 §5).
 *
 * <p>Consumes a self-describing framed authenticated-ciphertext stream (produced by the
 * forward CRYPT step) and emits the authenticated plaintext stream. The implementation must
 * verify the envelope version, the associated-data binding, and the authentication tag before
 * releasing any plaintext frame, and enforce the committed decoded length. It never
 * aggregates the whole object and never releases an unauthenticated plaintext frame.</p>
 *
 * <p>Reads are driven by the committed {@link EncryptionDescriptor} recorded with the
 * manifest (never rediscovered from the current policy catalog) and decrypt with the named
 * key generation only while the key provider retains it.</p>
 */
public interface EncryptionDecoderPort {

    /**
     * Decodes one framed authenticated-ciphertext stream.
     *
     * @param ciphertext the framed ciphertext-envelope byte stream
     * @param descriptor the committed CRYPT boundary descriptor (algorithm, envelope version,
     *                   tag size, non-secret key id/generation, framing, lengths, checksums)
     * @return the authenticated plaintext stream
     */
    Flux<DataBuffer> decode(
            Flux<DataBuffer> ciphertext,
            EncryptionDescriptor descriptor);
}
