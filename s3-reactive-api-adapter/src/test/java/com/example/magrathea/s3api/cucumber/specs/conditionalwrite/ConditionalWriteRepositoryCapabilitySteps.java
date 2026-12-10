package com.example.magrathea.s3api.cucumber.specs.conditionalwrite;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.Region;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.reactive.repository.application.ConditionalWriteNotSupportedException;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.reactive.s3testfixture.persistence.InMemoryReactiveBucketRepository;
import com.example.magrathea.reactive.s3testfixture.persistence.InMemoryReactiveS3ObjectRepository;
import io.cucumber.java.en.And;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public class ConditionalWriteRepositoryCapabilitySteps {

    private static final String BUCKET = "conditional-write-archive";
    private static final String OBJECT_KEY = "reports/compare-and-swap.json";
    private static final byte[] ORIGINAL_BODY = "original-v1".getBytes(StandardCharsets.UTF_8);
    private static final byte[] REPLACEMENT_BODY = "must-not-be-consumed".getBytes(StandardCharsets.UTF_8);
    private static final DefaultDataBufferFactory DATA_BUFFERS = new DefaultDataBufferFactory();

    private InMemoryReactiveBucketRepository bucketRepository;
    private InMemoryReactiveS3ObjectRepository objectRepository;
    private ReactiveObjectService objectService;
    private ObjectKey objectKey;
    private String originalEtag;
    private final AtomicBoolean replacementBodySubscribed = new AtomicBoolean();
    private ConditionalWriteNotSupportedException unsupportedFailure;

    @Given("ReactiveObjectService uses the in-memory repository without conditional-write support")
    public void serviceUsesRepositoryWithoutConditionalWriteSupport() {
        bucketRepository = new InMemoryReactiveBucketRepository();
        objectRepository = new InMemoryReactiveS3ObjectRepository();
        objectKey = ObjectKey.of(BUCKET, OBJECT_KEY);
        objectService = new ReactiveObjectService(objectRepository, objectRepository, bucketRepository);

        assertFalse(objectRepository instanceof com.example.magrathea.objectstore.reactive.repository.application.ConditionalS3ObjectWriteRepository,
            "the fixture must exercise an adapter without the atomic conditional-write port");
    }

    @And("bucket {string} contains committed object {string} with body {string}")
    public void bucketContainsCommittedObject(String bucketName, String key, String body) {
        assertEquals(BUCKET, bucketName);
        assertEquals(OBJECT_KEY, key);
        assertEquals(new String(ORIGINAL_BODY, StandardCharsets.UTF_8), body);

        bucketRepository.save(Bucket.create(
            Bucket.Id.generate(), bucketName, Region.US_EAST_1, StorageClass.STANDARD)).block();
        objectRepository.saveWithContent(
            S3Object.create(objectKey, StorageClass.STANDARD.name(), Map.of(), null,
                ObjectChecksum.of(Set.of()), ORIGINAL_BODY.length),
            Flux.just(DATA_BUFFERS.wrap(ORIGINAL_BODY.clone())),
            StorageClass.STANDARD.name()).block();

        var committed = objectRepository.findByBucketAndKey(objectKey).block();
        assertNotNull(committed, "the precondition must observe an already committed object");
        originalEtag = committed.etag();
        assertNotNull(originalEtag, "the fixture must provide the committed object's ETag");
        assertArrayEquals(ORIGINAL_BODY, readObjectBytes(objectKey));
    }

    @When("a replacement for {string} is submitted with If-Match set to an unmatched entity tag")
    public void replacementSubmittedWithUnmatchedIfMatch(String key) {
        assertEquals(OBJECT_KEY, key);
        Flux<DataBuffer> replacement = Flux.defer(() -> {
            replacementBodySubscribed.set(true);
            return Flux.just(DATA_BUFFERS.wrap(REPLACEMENT_BODY.clone()));
        });
        try {
            objectService.saveObjectWithContent(
                objectKey,
                StorageClass.STANDARD.name(),
                ObjectChecksum.of(Set.of()),
                null,
                "application/json",
                REPLACEMENT_BODY.length,
                Map.of(),
                replacement,
                new ConditionalWritePrecondition("\"stale-writer-etag\"", null)).block();
        } catch (ConditionalWriteNotSupportedException failure) {
            unsupportedFailure = failure;
        }
    }

    @Then("the service fails with ConditionalWriteNotSupportedException before subscribing to the replacement body")
    public void unsupportedFailurePrecedesBodySubscription() {
        assertNotNull(unsupportedFailure,
            "a repository without atomic compare-and-write support must reject the conditional request");
        assertFalse(replacementBodySubscribed.get(),
            "unsupported conditional writes must not consume the request body or fall back to unconditional save");
    }

    @And("the committed object ETag and exact body remain unchanged")
    public void committedObjectRemainsUnchanged() {
        var after = objectRepository.findByBucketAndKey(objectKey).block();
        assertNotNull(after, "the original object must remain committed");
        assertEquals(originalEtag, after.etag(), "the original ETag must remain committed");
        assertArrayEquals(ORIGINAL_BODY, readObjectBytes(objectKey));
    }

    private byte[] readObjectBytes(ObjectKey key) {
        DataBuffer joined = DataBufferUtils.join(objectRepository.getContent(key)).block();
        assertNotNull(joined, "the object content stream must remain available");
        try {
            byte[] bytes = new byte[joined.readableByteCount()];
            joined.read(bytes);
            return bytes;
        } finally {
            DataBufferUtils.release(joined);
        }
    }
}
