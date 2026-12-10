package com.example.magrathea.objectstore.reactive.repository.application;

import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import org.springframework.core.io.buffer.DataBuffer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Repository capability for atomically publishing S3 object writes under ETag conditions. */
public interface ConditionalS3ObjectWriteRepository {
    Mono<CommandResult<S3Object>> saveWithContentIfCondition(
            S3Object object,
            Flux<DataBuffer> content,
            String storageClass,
            ConditionalWritePrecondition precondition);
}
