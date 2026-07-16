package com.example.magrathea.storageengine.infrastructure.pipeline;

import org.springframework.core.io.buffer.DataBuffer;

/**
 * Infrastructure lifecycle observer for an exclusively owned fault-injection buffer copy.
 * Implementations must not retain the buffer; production wiring uses the allocation-free no-op.
 */
public interface LocalFaultBufferObserver {

    void copiedFrameCreated(DataBuffer copiedFrame);

    void copiedFrameReleasedAfterWrite();

    static LocalFaultBufferObserver noOp() {
        return NoOpHolder.INSTANCE;
    }

    final class NoOpHolder {
        private static final LocalFaultBufferObserver INSTANCE = new LocalFaultBufferObserver() {
            @Override public void copiedFrameCreated(DataBuffer copiedFrame) { }
            @Override public void copiedFrameReleasedAfterWrite() { }
        };

        private NoOpHolder() { }
    }
}
