package com.example.magrathea.objectstore.reactive.repository.application;

/** Raised when an S3 conditional write no longer matches the committed destination object. */
public final class ObjectWritePreconditionFailedException extends RuntimeException {
    public ObjectWritePreconditionFailedException() {
        super("the current object does not satisfy the write precondition");
    }
}
