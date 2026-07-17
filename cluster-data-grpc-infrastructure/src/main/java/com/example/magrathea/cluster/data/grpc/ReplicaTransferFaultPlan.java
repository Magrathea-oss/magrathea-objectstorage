package com.example.magrathea.cluster.data.grpc;

import com.example.magrathea.storageengine.cluster.application.TransferRequest;

/**
 * Optional replica-server interception seam.
 *
 * <p>Production composition uses {@link #none()}; deterministic fault behavior is supplied only by
 * the real-process acceptance application on its test classpath.
 */
public interface ReplicaTransferFaultPlan {
    /** May replace the expected transfer metadata before an unpublished sink is opened. */
    default TransferRequest rewrite(TransferRequest request) {
        return request;
    }

    /**
     * Runs after a received frame has been mapped and before its first sink presentation.
     * Test implementations may perform one finite, interruptible delay here.
     */
    default void beforePayload(TransferRequest request, long offset, int length)
            throws InterruptedException {
        // Production default deliberately has no effect.
    }

    /** Maps the declared offset presented to the ordinary sink; the default is identity. */
    default long deliveredOffset(TransferRequest request, long receivedOffset, int length) {
        return receivedOffset;
    }

    /**
     * Returns one or two sink presentations for the mapped frame. Values outside that closed
     * range are rejected by the server before any sink presentation.
     */
    default int deliveryCount(TransferRequest request, long receivedOffset, int length) {
        return 1;
    }

    static ReplicaTransferFaultPlan none() {
        return new ReplicaTransferFaultPlan() { };
    }
}
