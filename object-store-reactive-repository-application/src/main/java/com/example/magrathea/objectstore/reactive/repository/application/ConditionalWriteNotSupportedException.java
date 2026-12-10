package com.example.magrathea.objectstore.reactive.repository.application;

/** Raised when the selected repository cannot provide atomic conditional-write semantics. */
public final class ConditionalWriteNotSupportedException extends RuntimeException {
    public ConditionalWriteNotSupportedException() {
        super("the selected object repository does not support conditional writes");
    }
}
