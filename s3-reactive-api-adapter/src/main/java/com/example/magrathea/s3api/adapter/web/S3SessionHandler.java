package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.s3api.dto.query.CreateSessionQuery;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

/**
 * S3 Express One Zone session creation ({@code GET /{bucket}?session}, with legacy {@code POST} alias).
 * Verifies the target bucket exists and issues bounded session credentials.
 */
public class S3SessionHandler {

    private final ReactiveBucketService bucketService;

    public S3SessionHandler(ReactiveBucketService bucketService) {
        this.bucketService = bucketService;
    }

    /** GET /{bucket}?session — CreateSession */
    public Mono<ServerResponse> createSession(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var sessionMode = request.headers().firstHeader("x-amz-create-session-mode");
        if (sessionMode != null && !sessionMode.isBlank()
                && !"ReadOnly".equals(sessionMode)
                && !"ReadWrite".equals(sessionMode)) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "x-amz-create-session-mode must be ReadOnly or ReadWrite");
        }
        return bucketService.findByName(bucketName)
            .flatMap(bucket -> bucketService.createSession()
                .flatMap(token -> ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(CreateSessionQuery.from(token.value()))))
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }
}
