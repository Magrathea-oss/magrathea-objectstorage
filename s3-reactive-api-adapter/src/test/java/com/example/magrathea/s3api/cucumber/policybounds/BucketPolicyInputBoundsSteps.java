package com.example.magrathea.s3api.cucumber.policybounds;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.valueobject.Region;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.reactive.repository.application.CommandResult;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.s3api.testfixture.BucketPolicySizeFixture;
import com.example.magrathea.s3api.adapter.web.S3BucketConfigHandler;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import io.netty.buffer.PooledByteBufAllocator;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.NettyDataBuffer;
import org.springframework.core.io.buffer.NettyDataBufferFactory;
import org.springframework.http.HttpStatus;
import org.springframework.mock.web.reactive.function.server.MockServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class BucketPolicyInputBoundsSteps {
    private final ReactiveBucketService buckets = mock(ReactiveBucketService.class);
    private final NettyDataBufferFactory buffers = new NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT);
    private final List<NettyDataBuffer> delivered = new ArrayList<>();
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private String bucketName;
    private Flux<DataBuffer> input;
    private ServerResponse response;
    private String expectedPolicy;

    @Given("bucket {string} has an existing private policy")
    public void existingPrivatePolicy(String name) {
        bucketName = name;
        var bucket = Bucket.create(Bucket.Id.generate(), name, Region.US_EAST_1, StorageClass.STANDARD)
            .withBucketPolicy("{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Deny\"}]}");
        when(buckets.findByName(name)).thenReturn(Mono.just(bucket));
    }

    @Given("a valid 20480-byte private policy arrives in pooled chunks of 8192, 8192 and 4096 bytes")
    public void exactLimitChunks() {
        successfulPolicyChunks(BucketPolicySizeFixture.paddedPrivatePolicy(bucketName, 20480),
            8192, 8192, 4096);
    }

    @Given("a valid 20480-byte Unicode policy arrives in two pooled chunks split inside the UTF-8 encoding of {string}")
    public void splitUnicodeChunks(String character) {
        String policy = BucketPolicySizeFixture.paddedUnicodePrivatePolicy(bucketName, 20480);
        int index = policy.indexOf(character);
        assertTrue(index >= 0, "The policy fixture must contain the selected character");
        assertEquals(2, character.getBytes(StandardCharsets.UTF_8).length);
        int split = policy.substring(0, index).getBytes(StandardCharsets.UTF_8).length + 1;
        successfulPolicyChunks(policy, split, 20480 - split);
    }

    @Given("a policy with malformed UTF-8 arrives in two pooled chunks split within the invalid sequence")
    public void malformedUnicodeChunks() {
        String policy = BucketPolicySizeFixture.paddedUnicodePrivatePolicy(bucketName, 20480);
        int characterIndex = policy.indexOf('é');
        assertTrue(characterIndex >= 0, "The policy fixture must contain é");
        int split = policy.substring(0, characterIndex).getBytes(StandardCharsets.UTF_8).length + 1;
        byte[] bytes = policy.getBytes(StandardCharsets.UTF_8);
        assertEquals(0xc3, Byte.toUnsignedInt(bytes[split - 1]));
        assertEquals(0xa9, Byte.toUnsignedInt(bytes[split]));
        bytes[split] = 0x28;
        policyChunks(policy, bytes, split, bytes.length - split);
    }

    private void successfulPolicyChunks(String policy, int... sizes) {
        policyChunks(policy, policy.getBytes(StandardCharsets.UTF_8), sizes);
    }

    private void policyChunks(String policy, byte[] bytes, int... sizes) {
        expectedPolicy = policy;
        assertEquals(bytes.length, Arrays.stream(sizes).sum());
        when(buckets.updateBucket(any())).thenAnswer(invocation -> {
            Bucket updated = invocation.getArgument(0);
            return Mono.just(new CommandResult.Updated<>(updated, List.of(), 1));
        });
        input = Flux.<DataBuffer, Integer>generate(() -> 0, (index, sink) -> {
            if (index == sizes.length) {
                sink.complete();
                return index;
            }
            int start = 0;
            for (int i = 0; i < index; i++) {
                start += sizes[i];
            }
            var chunk = buffers.allocateBuffer(sizes[index]);
            chunk.write(Arrays.copyOfRange(bytes, start, start + sizes[index]));
            delivered.add(chunk);
            sink.next(chunk);
            return index + 1;
        });
    }

    @Given("the policy input supplies pooled chunks of 8192, 8192 and 4097 bytes followed by another chunk")
    public void pooledChunks() {
        int[] sizes = {8192, 8192, 4097, 8192};
        input = Flux.<DataBuffer, Integer>generate(() -> 0, (index, sink) -> {
            if (index == sizes.length) {
                sink.complete();
                return index;
            }
            var chunk = buffers.allocateBuffer(sizes[index]);
            chunk.write(new byte[sizes[index]]);
            delivered.add(chunk);
            sink.next(chunk);
            return index + 1;
        }).doOnCancel(() -> cancelled.set(true));
    }

    @When("the bucket-policy handler consumes the streamed request")
    public void consumeRequest() {
        var request = MockServerRequest.builder().pathVariable("bucket", bucketName).body(input);
        response = new S3BucketConfigHandler(buckets).putBucketPolicy(request).block(Duration.ofSeconds(5));
    }

    @Then("the handler returns HTTP 200 and updates the bucket with the exact policy")
    public void acceptedWithExactPolicy() {
        assertNotNull(response);
        assertEquals(HttpStatus.OK, response.statusCode());
        verify(buckets).updateBucket(org.mockito.ArgumentMatchers.argThat(updated ->
            expectedPolicy.equals(updated.bucketConfig().getBucketPolicy().orElse(null))));
    }

    @Then("all three pooled chunks delivered to the handler have been released")
    public void allThreeChunksReleased() {
        assertChunksReleased(3);
    }

    @Then("both pooled chunks delivered to the handler have been released")
    public void bothChunksReleased() {
        assertChunksReleased(2);
    }

    @Then("the handler returns HTTP 400 and does not update the bucket")
    public void rejectedWithoutUpdate() {
        assertNotNull(response);
        assertEquals(HttpStatus.BAD_REQUEST, response.statusCode());
        verify(buckets, never()).updateBucket(any());
    }

    @Then("it cancels the input before requesting the remaining chunk")
    public void cancelsBeforeRemainder() {
        assertTrue(cancelled.get(), "The over-limit input must be cancelled");
        assertEquals(3, delivered.size(), "Only chunks through the first excess byte may be requested");
    }

    @Then("all pooled chunks delivered to the handler have been released")
    public void allDeliveredChunksReleased() {
        assertChunksReleased(3);
    }

    private void assertChunksReleased(int expectedCount) {
        assertEquals(expectedCount, delivered.size());
        for (var chunk : delivered) {
            assertEquals(0, chunk.getNativeBuffer().refCnt(), "Every delivered pooled buffer must be released");
        }
    }
}
