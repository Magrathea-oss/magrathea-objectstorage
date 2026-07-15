package com.example.magrathea.storageengine.domain.valueobject;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Narrow value-object checks complementing the parameterized Cucumber requirement. */
class ErasureCodingConfigTest {

    @Test
    void fixedEc42IsAccepted() {
        ErasureCodingConfig ec = ErasureCodingConfig.of(4, 2);
        assertEquals(ErasureCodingConfig.FIXED_DATA_BLOCKS, ec.dataBlocks());
        assertEquals(ErasureCodingConfig.FIXED_PARITY_BLOCKS, ec.parityBlocks());
        assertEquals(ErasureCodingConfig.FIXED_TOTAL_BLOCKS,
                ec.dataBlocks() + ec.parityBlocks());
    }

    @Test
    void geometryOutsideBoundedEnvelopeIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> ErasureCodingConfig.of(1, 1));
        assertThrows(IllegalArgumentException.class, () -> ErasureCodingConfig.of(9, 1));
        assertThrows(IllegalArgumentException.class, () -> ErasureCodingConfig.of(2, 9));
        assertThrows(IllegalArgumentException.class, () -> ErasureCodingConfig.of(8, 5));
    }
}
