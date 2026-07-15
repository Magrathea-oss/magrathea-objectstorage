package com.example.magrathea.storageengine.fault.application;

/** Actions permitted by the bounded committed-EC-shard schema. */
public enum FaultAction {
    MAKE_COMMITTED_EC_SHARD_UNAVAILABLE,
    CORRUPT_COMMITTED_EC_SHARD_BYTE;

    public static FaultAction parse(String value) {
        try {
            return valueOf(value);
        } catch (IllegalArgumentException | NullPointerException unsupported) {
            throw new FaultInjectionException(
                    FaultInjectionException.Code.UNSUPPORTED_ACTION,
                    "unsupported committed EC shard fault action");
        }
    }
}
