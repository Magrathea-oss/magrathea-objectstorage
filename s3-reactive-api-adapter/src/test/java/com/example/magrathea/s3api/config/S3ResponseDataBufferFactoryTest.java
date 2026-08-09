package com.example.magrathea.s3api.config;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.NettyDataBuffer;
import org.springframework.core.io.buffer.NettyDataBufferFactory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;

class S3ResponseDataBufferFactoryTest {

    @Test
    void configuredFactoryAllocatesTheNativeBufferUsedByTheResponse() {
        var configured = new S3ApiConfig().s3ResponseDataBufferFactory();
        var factory = assertInstanceOf(NettyDataBufferFactory.class, configured);
        NettyDataBuffer buffer = assertInstanceOf(NettyDataBuffer.class, factory.allocateBuffer(3));
        try {
            buffer.write(new byte[]{1, 2, 3});
            assertSame(buffer.getNativeBuffer(), NettyDataBufferFactory.toByteBuf(buffer));
        } finally {
            DataBufferUtils.release(buffer);
        }
    }

    @Test
    void configuredFactoryWrapsBytesInTheNativeResponseBufferWithoutCopying() {
        var configured = new S3ApiConfig().s3ResponseDataBufferFactory();
        var factory = assertInstanceOf(NettyDataBufferFactory.class, configured);
        byte[] bytes = {1, 2, 3};
        NettyDataBuffer buffer = assertInstanceOf(NettyDataBuffer.class, factory.wrap(bytes));
        try {
            assertSame(bytes, buffer.getNativeBuffer().array());
            assertSame(buffer.getNativeBuffer(), NettyDataBufferFactory.toByteBuf(buffer));
            bytes[0] = 9;
            assertEquals(9, buffer.getByte(0));
        } finally {
            DataBufferUtils.release(buffer);
        }
    }
}
