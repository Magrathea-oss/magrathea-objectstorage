package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.objectstore.domain.valueobject.UploadPart;
import com.example.magrathea.reactive.application.service.ReactiveMultipartUploadService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.capacity.S3CapacityProperties;
import com.example.magrathea.s3api.config.JacksonXmlCodecConfig;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.server.HandlerStrategies;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.RequestPredicates;
import org.springframework.web.reactive.function.server.RouterFunctions;
import tools.jackson.dataformat.xml.XmlMapper;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class S3MultipartHandlerListPartsTest {

    @Test
    void abortedUploadReturnsNoSuchUploadInsteadOfRetiredPartMetadata() {
        UploadId uploadId = UploadId.of("uploadExpired057");
        MultipartUpload aborted = MultipartUpload.create(
                        MultipartUpload.Id.of("aggregate-expired-057"),
                        Bucket.Id.of("ep10-cluster-multipart-expiry"),
                        ObjectKey.of("ep10-cluster-multipart-expiry",
                                "expired-ledger.bin"),
                        uploadId)
                .withPart(UploadPart.create(PartNumber.of(1), "\"part-etag\"", 5))
                .withAborted();

        ReactiveMultipartUploadService multipartService =
                mock(ReactiveMultipartUploadService.class);
        when(multipartService.findById(uploadId)).thenReturn(Mono.just(aborted));
        S3MultipartHandler handler = new S3MultipartHandler(
                multipartService,
                mock(ReactiveObjectService.class),
                mock(S3MultipartPartStore.class),
                new S3CapacityProperties());
        var handlerStrategies = HandlerStrategies.builder()
                .codecs(codecs -> codecs.customCodecs().register(
                        new JacksonXmlCodecConfig.JacksonXmlEncoder(
                                XmlMapper.builder())))
                .build();
        WebTestClient client = WebTestClient.bindToRouterFunction(
                        RouterFunctions.route(RequestPredicates.GET("/{bucket}/{key}"),
                                handler::listParts))
                .handlerStrategies(handlerStrategies)
                .configureClient()
                .build();

        String body = client.get()
                .uri("/ep10-cluster-multipart-expiry/expired-ledger.bin"
                        + "?uploadId=" + uploadId.value())
                .exchange()
                .expectStatus().isNotFound()
                .expectHeader().contentTypeCompatibleWith("application/xml")
                .expectBody(String.class)
                .returnResult()
                .getResponseBody();

        assertThat(body).contains("NoSuchUpload").doesNotContain("part-etag");
    }
}
