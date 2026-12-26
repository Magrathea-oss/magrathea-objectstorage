package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.BucketWebsiteConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.adapter.web.headers.S3Header;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.server.RequestPredicate;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

import java.util.Locale;

/**
 * S3 Static Website Hosting endpoint handler.
 *
 * <p>Serves bucket static websites configured via {@code PutBucketWebsite} on both
 * the path-based website prefix ({@code /_website/{bucket}/...}) and virtual-hosted
 * website hosts ({@code Host: {bucket}.s3-website.*}). Supports {@code RedirectAllRequestsTo},
 * {@code IndexDocument} (root and subdirectory resolution with trailing-slash redirect),
 * object-level {@code x-amz-website-redirect-location}, and real stored {@code ErrorDocument}
 * payloads on 404.</p>
 */
public final class S3WebsiteHandler {

    private static final String VIRTUAL_HOST_MARKER = ".s3-website.";

    private final ReactiveBucketService bucketService;
    private final ReactiveObjectService objectService;

    public S3WebsiteHandler(ReactiveBucketService bucketService,
                            ReactiveObjectService objectService) {
        this.bucketService = bucketService;
        this.objectService = objectService;
    }

    /** Predicate matching virtual-hosted S3 website requests ({bucket}.s3-website.*). */
    public static RequestPredicate isVirtualHostedWebsiteRequest() {
        return request -> {
            HttpMethod method = request.method();
            if (method != HttpMethod.GET && method != HttpMethod.HEAD) {
                return false;
            }
            String host = request.headers().firstHeader("Host");
            return extractVirtualHostedBucket(host) != null;
        };
    }

    /** Handles GET/HEAD /_website/{bucket} and /_website/{bucket}/{*path}. */
    public Mono<ServerResponse> handlePathHosted(ServerRequest request) {
        String bucket = request.pathVariable("bucket");
        String rawPath = request.pathVariables().getOrDefault("path", "");
        String fullPath = request.path();
        boolean trailingSlash = fullPath.endsWith("/");
        String relativePath = normalizeRelativePath(rawPath, trailingSlash);
        if (relativePath == null) {
            return htmlError(HttpStatus.BAD_REQUEST, "InvalidArgument", "Invalid website path");
        }
        return serveWebsite(request, bucket, relativePath, fullPath);
    }

    /** Handles GET/HEAD on virtual-hosted {bucket}.s3-website.* endpoints. */
    public Mono<ServerResponse> handleVirtualHosted(ServerRequest request) {
        String host = request.headers().firstHeader("Host");
        String bucket = extractVirtualHostedBucket(host);
        if (bucket == null || bucket.isBlank()) {
            return htmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found");
        }
        String fullPath = request.path();
        String relativePath = normalizeRelativePath(fullPath, fullPath.endsWith("/"));
        if (relativePath == null) {
            return htmlError(HttpStatus.BAD_REQUEST, "InvalidArgument", "Invalid website path");
        }
        return serveWebsite(request, bucket, relativePath, fullPath);
    }

    private Mono<ServerResponse> serveWebsite(
            ServerRequest request,
            String bucketName,
            String relativePath,
            String originalRequestPath) {
        boolean headOnly = request.method() == HttpMethod.HEAD;
        return bucketService.findByName(bucketName)
            .flatMap(bucket -> {
                BucketWebsiteConfiguration website = bucket.bucketConfig() != null
                    ? bucket.bucketConfig().getWebsiteConfiguration().orElse(null)
                    : null;
                if (website == null || !website.hasWebsite()) {
                    return htmlError(HttpStatus.NOT_FOUND, "NoSuchWebsiteConfiguration",
                        "The specified bucket does not have a website configuration");
                }
                // 1. RedirectAllRequestsTo takes precedence over all document serving.
                String redirectAll = website.redirectAllRequestsTo();
                if (redirectAll != null && !redirectAll.isBlank()) {
                    String protocol = website.routingRuleRedirectProtocol() != null
                            && !website.routingRuleRedirectProtocol().isBlank()
                        ? website.routingRuleRedirectProtocol()
                        : "http";
                    String suffix = relativePath.isEmpty() ? "" : "/" + relativePath;
                    String location = protocol + "://" + redirectAll + suffix;
                    return ServerResponse.status(HttpStatus.MOVED_PERMANENTLY)
                        .header("Location", location)
                        .build();
                }

                // 2. Root or directory path -> resolve IndexDocument.
                String indexDoc = website.indexDocument();
                if (relativePath.isEmpty() || relativePath.endsWith("/")) {
                    if (indexDoc == null || indexDoc.isBlank()) {
                        return serveErrorDocument(bucket, website, headOnly);
                    }
                    String targetKey = relativePath + stripLeadingSlash(indexDoc);
                    return serveStoredObjectOrError(bucket, website, targetKey, headOnly);
                }

                // 3. Direct object key, falling back to trailing-slash directory index redirect or ErrorDocument.
                ObjectKey directKey = ObjectKey.of(bucketName, relativePath);
                if (S3InternalObjectKeys.isInternal(directKey)) {
                    return serveErrorDocument(bucket, website, headOnly);
                }
                return objectService.getObject(directKey)
                    .flatMap(obj -> serveObject(obj, headOnly))
                    .switchIfEmpty(Mono.defer(() -> {
                        if (indexDoc != null && !indexDoc.isBlank()) {
                            ObjectKey dirIndexKey = ObjectKey.of(
                                bucketName, relativePath + "/" + stripLeadingSlash(indexDoc));
                            return objectService.objectExists(dirIndexKey)
                                .flatMap(exists -> {
                                    if (Boolean.TRUE.equals(exists)) {
                                        String redirectLocation = originalRequestPath.endsWith("/")
                                            ? originalRequestPath
                                            : originalRequestPath + "/";
                                        return ServerResponse.status(HttpStatus.FOUND)
                                            .header("Location", redirectLocation)
                                            .build();
                                    }
                                    return serveErrorDocument(bucket, website, headOnly);
                                });
                        }
                        return serveErrorDocument(bucket, website, headOnly);
                    }));
            })
            .switchIfEmpty(htmlError(HttpStatus.NOT_FOUND, "NoSuchBucket",
                "The specified bucket does not exist"));
    }

    private Mono<ServerResponse> serveStoredObjectOrError(
            Bucket bucket,
            BucketWebsiteConfiguration website,
            String key,
            boolean headOnly) {
        ObjectKey objectKey = ObjectKey.of(bucket.name(), key);
        if (S3InternalObjectKeys.isInternal(objectKey)) {
            return serveErrorDocument(bucket, website, headOnly);
        }
        return objectService.getObject(objectKey)
            .flatMap(obj -> serveObject(obj, headOnly))
            .switchIfEmpty(Mono.defer(() -> serveErrorDocument(bucket, website, headOnly)));
    }

    private Mono<ServerResponse> serveObject(S3Object obj, boolean headOnly) {
        String redirectLocation = obj.userMetadata() != null
            ? obj.userMetadata().get(S3Header.X_AMZ_WEBSITE_REDIRECT_LOCATION.headerName())
            : null;
        if (redirectLocation != null && !redirectLocation.isBlank()) {
            return ServerResponse.status(HttpStatus.MOVED_PERMANENTLY)
                .header("Location", redirectLocation)
                .build();
        }
        MediaType contentType = mediaTypeForKey(obj.key().key());
        String etag = obj.etag() != null ? obj.etag() : "\"\"";
        if (headOnly) {
            return ServerResponse.ok()
                .contentType(contentType)
                .header("ETag", etag)
                .header("Content-Length", String.valueOf(obj.size()))
                .build();
        }
        return objectService.getIntegrityVerifiedObjectWithContent(obj.key())
            .flatMap(oc -> ServerResponse.ok()
                .contentType(contentType)
                .header("ETag", etag)
                .header("Content-Length", String.valueOf(oc.object().size()))
                .body(BodyInserters.fromDataBuffers(S3StreamingBody.bounded(oc.content()))));
    }

    private Mono<ServerResponse> serveErrorDocument(
            Bucket bucket,
            BucketWebsiteConfiguration website,
            boolean headOnly) {
        String errorDoc = website.errorDocument();
        if (errorDoc != null && !errorDoc.isBlank()) {
            ObjectKey errorKey = ObjectKey.of(bucket.name(), stripLeadingSlash(errorDoc));
            return objectService.getObject(errorKey)
                .flatMap(obj -> {
                    MediaType contentType = mediaTypeForKey(errorKey.key());
                    if (headOnly) {
                        return ServerResponse.status(HttpStatus.NOT_FOUND)
                            .contentType(contentType)
                            .header("Content-Length", String.valueOf(obj.size()))
                            .build();
                    }
                    return objectService.getIntegrityVerifiedObjectWithContent(errorKey)
                        .flatMap(oc -> ServerResponse.status(HttpStatus.NOT_FOUND)
                            .contentType(contentType)
                            .header("Content-Length", String.valueOf(oc.object().size()))
                            .body(BodyInserters.fromDataBuffers(S3StreamingBody.bounded(oc.content()))));
                })
                .switchIfEmpty(htmlError(HttpStatus.NOT_FOUND, "NoSuchKey",
                    "The specified key does not exist."));
        }
        return htmlError(HttpStatus.NOT_FOUND, "NoSuchKey",
            "The specified key does not exist.");
    }

    private static Mono<ServerResponse> htmlError(HttpStatus status, String code, String message) {
        String html = "<html><head><title>" + status.value() + " " + code + "</title></head>"
            + "<body><h1>" + status.value() + " " + code + "</h1><p>" + message + "</p></body></html>";
        return ServerResponse.status(status)
            .contentType(MediaType.TEXT_HTML)
            .bodyValue(html);
    }

    private static String extractVirtualHostedBucket(String hostHeader) {
        if (hostHeader == null || hostHeader.isBlank()) {
            return null;
        }
        String hostWithoutPort = hostHeader.trim().toLowerCase(Locale.ROOT);
        int colon = hostWithoutPort.indexOf(':');
        if (colon >= 0) {
            hostWithoutPort = hostWithoutPort.substring(0, colon);
        }
        int markerIdx = hostWithoutPort.indexOf(VIRTUAL_HOST_MARKER);
        if (markerIdx <= 0) {
            return null;
        }
        return hostWithoutPort.substring(0, markerIdx);
    }

    private static String normalizeRelativePath(String rawPath, boolean preserveTrailingSlash) {
        String cleaned = rawPath == null ? "" : rawPath;
        while (cleaned.startsWith("/")) {
            cleaned = cleaned.substring(1);
        }
        if (cleaned.contains("..")) {
            return null;
        }
        if (cleaned.isEmpty()) {
            return "";
        }
        if (preserveTrailingSlash && !cleaned.endsWith("/")) {
            return cleaned + "/";
        }
        return cleaned;
    }

    private static String stripLeadingSlash(String path) {
        String s = path;
        while (s.startsWith("/")) {
            s = s.substring(1);
        }
        return s;
    }

    private static MediaType mediaTypeForKey(String key) {
        String lower = key.toLowerCase(Locale.ROOT);
        if (lower.endsWith(".html") || lower.endsWith(".htm")) return MediaType.TEXT_HTML;
        if (lower.endsWith(".css")) return MediaType.parseMediaType("text/css");
        if (lower.endsWith(".js") || lower.endsWith(".mjs")) return MediaType.parseMediaType("application/javascript");
        if (lower.endsWith(".json")) return MediaType.APPLICATION_JSON;
        if (lower.endsWith(".xml")) return MediaType.APPLICATION_XML;
        if (lower.endsWith(".txt")) return MediaType.TEXT_PLAIN;
        if (lower.endsWith(".svg")) return MediaType.parseMediaType("image/svg+xml");
        if (lower.endsWith(".png")) return MediaType.IMAGE_PNG;
        if (lower.endsWith(".jpg") || lower.endsWith(".jpeg")) return MediaType.IMAGE_JPEG;
        return MediaType.APPLICATION_OCTET_STREAM;
    }
}
