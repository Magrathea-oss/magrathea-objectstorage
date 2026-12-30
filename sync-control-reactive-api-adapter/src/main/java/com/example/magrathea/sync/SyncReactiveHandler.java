package com.example.magrathea.sync;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry;
import com.example.magrathea.objectstore.reactive.repository.application.BucketNotFoundException;
import com.example.magrathea.objectstore.reactive.repository.application.NoSuchVersionException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectWritePreconditionFailedException;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Reactive HTTP/2 &amp; REST handler for the 5th protocol
 * ({@code sync-control-reactive-api-adapter} — <b>Magrathea Drive</b>) layered 100% over untouched
 * {@code object-store-reactive-application} services ({@link ReactiveBucketService} and
 * {@link ReactiveObjectService}).
 */
public final class SyncReactiveHandler {

    private static final Pattern RANGE_HEADER = Pattern.compile("bytes=(\\d+)-(\\d*)");
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final ReactiveBucketService bucketService;
    private final ReactiveObjectService objectService;
    private final SyncDeltaCursorHub cursorHub;
    private final SyncAuthenticationSupport authSupport;
    private final SyncProperties properties;

    public SyncReactiveHandler(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            SyncDeltaCursorHub cursorHub,
            SyncAuthenticationSupport authSupport,
            SyncProperties properties) {
        this.bucketService = Objects.requireNonNull(bucketService, "bucketService");
        this.objectService = Objects.requireNonNull(objectService, "objectService");
        this.cursorHub = Objects.requireNonNull(cursorHub, "cursorHub");
        this.authSupport = Objects.requireNonNull(authSupport, "authSupport");
        this.properties = Objects.requireNonNull(properties, "properties");
    }

    public Mono<ServerResponse> handle(ServerRequest request) {
        String rawPath = request.uri().getRawPath();
        String base = properties.getBasePath();
        String subPath = rawPath.startsWith(base) ? rawPath.substring(base.length()) : rawPath;
        if (subPath.isEmpty()) subPath = "/";

        if (HttpMethod.POST.equals(request.method()) && "/auth/token".equals(subPath)) {
            return handleTokenExchange(request);
        }
        if (HttpMethod.GET.equals(request.method()) && ("/".equals(subPath) || "/status".equals(subPath))) {
            return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(Map.of(
                "protocol", "magrathea-drive-sync-v1",
                "status", "Active",
                "latestCursor", cursorHub.latestCursor(),
                "capabilities", List.of(
                    "push-delta-cursor-stream",
                    "files-on-demand-range-hydration",
                    "if-match-conflict-detection",
                    "zero-copy-move-rename",
                    "version-rewind",
                    "auto-multipart-large-files")));
        }

        final String routePath = subPath;
        return authSupport.authenticate(request)
            .switchIfEmpty(Mono.error(new UnauthorizedSyncException()))
            .flatMap(principal -> dispatchAuthenticated(request, routePath))
            .onErrorResume(UnauthorizedSyncException.class, e ->
                ServerResponse.status(HttpStatus.UNAUTHORIZED)
                    .header(HttpHeaders.WWW_AUTHENTICATE, "Bearer realm=\"magrathea-drive\"")
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(Map.of("error", "Unauthorized", "message", "Valid Magrathea Drive credentials required")))
            .onErrorResume(BucketNotFoundException.class, e ->
                jsonError(HttpStatus.NOT_FOUND, "NoSuchBucket", e.getMessage()))
            .onErrorResume(NoSuchVersionException.class, e ->
                jsonError(HttpStatus.NOT_FOUND, "NoSuchVersion", e.getMessage()))
            .onErrorResume(ObjectWritePreconditionFailedException.class, e ->
                jsonError(HttpStatus.PRECONDITION_FAILED, "ConflictPreconditionFailed", e.getMessage()));
    }

    private Mono<ServerResponse> handleTokenExchange(ServerRequest request) {
        return request.bodyToMono(Map.class)
            .defaultIfEmpty(Map.of())
            .flatMap(body -> {
                String user = body.get("username") != null ? body.get("username").toString() : null;
                String pass = body.get("password") != null ? body.get("password").toString() : null;
                return authSupport.issueToken(user, pass)
                    .flatMap(sess -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(Map.of(
                            "accessToken", sess.token(),
                            "principal", sess.principal(),
                            "expiresAt", sess.expiresAt().toString())))
                    .switchIfEmpty(jsonError(HttpStatus.UNAUTHORIZED, "InvalidCredentials", "Authentication failed"));
            });
    }

    private Mono<ServerResponse> dispatchAuthenticated(ServerRequest request, String subPath) {
        String trimmed = subPath.startsWith("/") ? subPath.substring(1) : subPath;
        int firstSlash = trimmed.indexOf('/');
        if (firstSlash <= 0) {
            return jsonError(HttpStatus.BAD_REQUEST, "InvalidSyncRoute", "Expected /sync/v1/{bucket}/{operation}");
        }
        String bucket = decodeSegment(trimmed.substring(0, firstSlash));
        String rest = trimmed.substring(firstSlash + 1);
        HttpMethod method = request.method();

        if (HttpMethod.GET.equals(method) && "changes".equals(rest)) {
            return handleGetChanges(request, bucket);
        }
        if (HttpMethod.GET.equals(method) && "stream".equals(rest)) {
            return handlePushStream(request, bucket);
        }
        if (HttpMethod.POST.equals(method) && "move".equals(rest)) {
            return handleZeroCopyMove(request, bucket);
        }
        if (rest.startsWith("files/")) {
            String key = decodeKeyPath(rest.substring("files/".length()));
            if (HttpMethod.PUT.equals(method)) {
                return handlePutFile(request, bucket, key);
            }
            if (HttpMethod.GET.equals(method) || HttpMethod.HEAD.equals(method)) {
                return handleGetOrHydrateFile(request, bucket, key, HttpMethod.HEAD.equals(method));
            }
            if (HttpMethod.DELETE.equals(method)) {
                return handleDeleteFile(bucket, key);
            }
        }
        if (HttpMethod.GET.equals(method) && rest.startsWith("versions/")) {
            String key = decodeKeyPath(rest.substring("versions/".length()));
            return handleListVersions(bucket, key);
        }
        if (HttpMethod.POST.equals(method) && rest.startsWith("rewind/")) {
            String key = decodeKeyPath(rest.substring("rewind/".length()));
            return handleVersionRewind(request, bucket, key);
        }
        return jsonError(HttpStatus.NOT_FOUND, "UnknownSyncEndpoint", "Unknown Drive sync route: " + subPath);
    }

    private Mono<ServerResponse> handleGetChanges(ServerRequest request, String bucket) {
        long since = request.queryParam("since").map(Long::parseLong).orElse(0L);
        String prefix = request.queryParam("prefix").orElse("");
        int limit = request.queryParam("limit").map(Integer::parseInt).orElse(500);
        return bucketService.findByName(bucket)
            .switchIfEmpty(Mono.error(new BucketNotFoundException(bucket)))
            .flatMap(b -> cursorHub.changesSinceAsync(bucket, since, prefix, limit))
            .flatMap(events -> {
                long nextCursor = events.isEmpty()
                    ? Math.max(since, cursorHub.latestCursor())
                    : Math.max(cursorHub.latestCursor(), events.getLast().cursor());
                return ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(Map.of(
                        "bucket", bucket,
                        "sinceCursor", since,
                        "nextCursor", nextCursor,
                        "events", events.stream().map(SyncReactiveHandler::eventToMap).toList()));
            });
    }

    private Mono<ServerResponse> handlePushStream(ServerRequest request, String bucket) {
        long since = request.queryParam("since").map(Long::parseLong).orElse(cursorHub.latestCursor());
        String prefix = request.queryParam("prefix").orElse("");
        int maxEvents = request.queryParam("maxEvents").map(Integer::parseInt).orElse(0);

        return bucketService.findByName(bucket)
            .switchIfEmpty(Mono.error(new BucketNotFoundException(bucket)))
            .flatMap(b -> {
                Flux<SyncDeltaCursorHub.SyncDeltaEvent> deltaFlux =
                    cursorHub.streamBucketChanges(bucket, since, prefix);
                if (maxEvents > 0) {
                    deltaFlux = deltaFlux.take(maxEvents);
                }
                Flux<ServerSentEvent<String>> sse = deltaFlux.map(ev -> {
                    try {
                        return ServerSentEvent.<String>builder()
                            .id(Long.toString(ev.cursor()))
                            .event("sync-delta")
                            .data(MAPPER.writeValueAsString(eventToMap(ev)))
                            .build();
                    } catch (Exception e) {
                        throw new IllegalStateException(e);
                    }
                });
                if (maxEvents <= 0) {
                    Flux<ServerSentEvent<String>> heartbeat = Flux.interval(Duration.ZERO, Duration.ofSeconds(15))
                        .map(i -> ServerSentEvent.<String>builder()
                            .event(i == 0L ? "connected" : "heartbeat")
                            .data("{\"cursor\":" + cursorHub.latestCursor() + "}")
                            .build());
                    sse = Flux.merge(heartbeat, sse);
                }
                return ServerResponse.ok()
                    .contentType(MediaType.TEXT_EVENT_STREAM)
                    .body(BodyInserters.fromServerSentEvents(sse));
            });
    }

    private Mono<ServerResponse> handlePutFile(ServerRequest request, String bucket, String key) {
        String ifMatch = request.headers().firstHeader(HttpHeaders.IF_MATCH);
        String ifNoneMatch = request.headers().firstHeader(HttpHeaders.IF_NONE_MATCH);
        ConditionalWritePrecondition precondition = new ConditionalWritePrecondition(ifMatch, ifNoneMatch);
        long contentLen = request.headers().contentLength().orElse(-1L);
        String contentType = request.headers().firstHeader(HttpHeaders.CONTENT_TYPE);
        Map<String, String> meta = new LinkedHashMap<>();
        if (contentType != null && !contentType.isBlank()) {
            meta.put("x-magrathea-internal-content-type", contentType);
        }

        ObjectKey objKey = ObjectKey.of(bucket, key);
        return objectService.saveStreamWithAutoMultipart(
                objKey,
                "STANDARD",
                ObjectChecksum.of(Set.of()),
                null,
                contentType,
                contentLen,
                meta,
                request.bodyToFlux(DataBuffer.class),
                precondition)
            .flatMap(res -> {
                S3Object saved = res.object();
                var ev = cursorHub.recordDirectMutation(
                    bucket, key, "UPSERT", saved.size(), saved.etag());
                Map<String, Object> out = new LinkedHashMap<>();
                out.put("bucket", bucket);
                out.put("key", key);
                out.put("sizeBytes", saved.size());
                out.put("etag", saved.etag() == null ? "" : saved.etag().replace("\"", ""));
                out.put("versionId", res.versionId() == null ? "" : res.versionId());
                out.put("cursor", ev.cursor());
                return ServerResponse.ok()
                    .header(HttpHeaders.ETAG, saved.etag() == null ? "\"\"" : saved.etag())
                    .header("X-Magrathea-Sync-Cursor", Long.toString(ev.cursor()))
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(out);
            });
    }

    private Mono<ServerResponse> handleGetOrHydrateFile(
            ServerRequest request, String bucket, String key, boolean headOnly) {
        ObjectKey objKey = ObjectKey.of(bucket, key);
        String rangeHeader = request.headers().firstHeader(HttpHeaders.RANGE);
        return objectService.findByBucketAndKey(objKey)
            .filter(ActiveS3Object.class::isInstance)
            .flatMap(obj -> {
                String etag = obj.etag() == null ? "\"\"" : obj.etag();
                if (headOnly) {
                    return ServerResponse.ok()
                        .header(HttpHeaders.ETAG, etag)
                        .header(HttpHeaders.ACCEPT_RANGES, "bytes")
                        .contentLength(obj.size())
                        .build();
                }
                if (rangeHeader != null && !rangeHeader.isBlank()) {
                    Matcher m = RANGE_HEADER.matcher(rangeHeader.trim());
                    if (!m.matches()) {
                        return ServerResponse.status(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE)
                            .header(HttpHeaders.CONTENT_RANGE, "bytes */" + obj.size())
                            .build();
                    }
                    long start = Long.parseLong(m.group(1));
                    long end = m.group(2).isEmpty() ? obj.size() - 1 : Math.min(obj.size() - 1, Long.parseLong(m.group(2)));
                    if (start > end || start >= obj.size()) {
                        return ServerResponse.status(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE)
                            .header(HttpHeaders.CONTENT_RANGE, "bytes */" + obj.size())
                            .build();
                    }
                    long sliceLen = end - start + 1;
                    return objectService.prepareIntegrityVerifiedRangeContent(objKey, start, end)
                        .flatMap(rc -> {
                            Flux<DataBuffer> bodyStream = rc.preSliced()
                                ? rc.stream()
                                : sliceRangeStream(rc.stream(), start, end);
                            return ServerResponse.status(HttpStatus.PARTIAL_CONTENT)
                                .header(HttpHeaders.ETAG, etag)
                                .header(HttpHeaders.ACCEPT_RANGES, "bytes")
                                .header(HttpHeaders.CONTENT_RANGE, "bytes " + start + "-" + end + "/" + obj.size())
                                .contentLength(sliceLen)
                                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                                .body(BodyInserters.fromDataBuffers(bodyStream));
                        });
                }
                return ServerResponse.ok()
                    .header(HttpHeaders.ETAG, etag)
                    .header(HttpHeaders.ACCEPT_RANGES, "bytes")
                    .contentLength(obj.size())
                    .contentType(MediaType.APPLICATION_OCTET_STREAM)
                    .body(BodyInserters.fromDataBuffers(objectService.getContent(objKey)));
            })
            .switchIfEmpty(jsonError(HttpStatus.NOT_FOUND, "NoSuchKey", "File not found: " + key));
    }

    private Mono<ServerResponse> handleDeleteFile(String bucket, String key) {
        ObjectKey objKey = ObjectKey.of(bucket, key);
        return objectService.deleteObjectVersioned(objKey, null)
            .flatMap(outcome -> {
                var ev = cursorHub.recordDirectMutation(bucket, key, "DELETE", 0L, "");
                return ServerResponse.ok()
                    .header("X-Magrathea-Sync-Cursor", Long.toString(ev.cursor()))
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(Map.of(
                        "bucket", bucket,
                        "key", key,
                        "deleted", true,
                        "deleteMarker", outcome.deleteMarker(),
                        "cursor", ev.cursor()));
            });
    }

    private Mono<ServerResponse> handleZeroCopyMove(ServerRequest request, String bucket) {
        return request.bodyToMono(Map.class)
            .flatMap(body -> {
                String sourceKey = body.get("sourceKey") != null ? body.get("sourceKey").toString() : "";
                String targetKey = body.get("targetKey") != null ? body.get("targetKey").toString() : "";
                if (sourceKey.isBlank() || targetKey.isBlank()) {
                    return jsonError(HttpStatus.BAD_REQUEST, "InvalidMove", "sourceKey and targetKey are required");
                }
                if (sourceKey.endsWith("/")) {
                    String destPrefix = targetKey.endsWith("/") ? targetKey : targetKey + "/";
                    return objectService.findByBucket(bucket)
                        .filter(ActiveS3Object.class::isInstance)
                        .filter(o -> o.key().key().startsWith(sourceKey))
                        .collectList()
                        .flatMap(matches -> Flux.fromIterable(matches)
                            .concatMap(obj -> moveSingleObject(
                                bucket,
                                obj,
                                destPrefix + obj.key().key().substring(sourceKey.length())))
                            .count()
                            .flatMap(movedCount -> ServerResponse.ok()
                                .contentType(MediaType.APPLICATION_JSON)
                                .bodyValue(Map.of(
                                    "bucket", bucket,
                                    "movedCount", movedCount,
                                    "latestCursor", cursorHub.latestCursor()))));
                }
                return objectService.findByBucketAndKey(ObjectKey.of(bucket, sourceKey))
                    .filter(ActiveS3Object.class::isInstance)
                    .switchIfEmpty(Mono.error(new IllegalArgumentException("Source key not found: " + sourceKey)))
                    .flatMap(obj -> moveSingleObject(bucket, obj, targetKey)
                        .flatMap(ev -> ServerResponse.ok()
                            .contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(Map.of(
                                "bucket", bucket,
                                "sourceKey", sourceKey,
                                "targetKey", targetKey,
                                "movedCount", 1,
                                "cursor", ev.cursor()))))
                    .onErrorResume(IllegalArgumentException.class, e ->
                        jsonError(HttpStatus.NOT_FOUND, "NoSuchKey", e.getMessage()));
            });
    }

    private Mono<SyncDeltaCursorHub.SyncDeltaEvent> moveSingleObject(
            String bucket, S3Object src, String destKeyName) {
        ObjectKey destKey = ObjectKey.of(bucket, destKeyName);
        long size = src.size();
        String etag = src.etag() != null ? src.etag() : "\"\"";
        return objectService.renameObject(bucket, src.key(), destKey)
            .then(Mono.fromSupplier(() -> {
                cursorHub.recordDirectMutation(bucket, src.key().key(), "DELETE", 0L, "");
                return cursorHub.recordDirectMutation(bucket, destKeyName, "MOVE", size, etag);
            }));
    }

    private Mono<ServerResponse> handleListVersions(String bucket, String key) {
        return objectService.listObjectVersions(bucket, key)
            .filter(v -> v.key().key().equals(key))
            .collectList()
            .flatMap(versions -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of(
                    "bucket", bucket,
                    "key", key,
                    "versions", versions.stream().map(SyncReactiveHandler::versionToMap).toList())));
    }

    private Mono<ServerResponse> handleVersionRewind(ServerRequest request, String bucket, String key) {
        String versionId = request.queryParam("versionId").orElse("");
        if (versionId.isBlank()) {
            return jsonError(HttpStatus.BAD_REQUEST, "MissingVersionId", "versionId query parameter is required");
        }
        ObjectKey objKey = ObjectKey.of(bucket, key);
        return objectService.getIntegrityVerifiedVersionWithContent(objKey, versionId)
            .flatMap(vc -> {
                ObjectVersionEntry entry = vc.version();
                return objectService.saveVersionedObjectWithContent(
                        objKey,
                        entry.storageClass() != null ? entry.storageClass() : "STANDARD",
                        ObjectChecksum.of(Set.of()),
                        null,
                        null,
                        entry.size(),
                        entry.userMetadata() != null ? entry.userMetadata() : Map.of(),
                        vc.content(),
                        ConditionalWritePrecondition.unconditional())
                    .doOnError(err -> vc.content().subscribe(DataBufferUtils::release, ignored -> {}))
                    .flatMap(rewound -> {
                        var ev = cursorHub.recordDirectMutation(
                            bucket, key, "REWIND", rewound.object().size(), rewound.object().etag());
                        return ServerResponse.ok()
                            .contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(Map.of(
                                "bucket", bucket,
                                "key", key,
                                "rewoundFromVersionId", versionId,
                                "newVersionId", rewound.versionId() == null ? "" : rewound.versionId(),
                                "sizeBytes", rewound.object().size(),
                                "cursor", ev.cursor()));
                    });
            });
    }

    private static Map<String, Object> eventToMap(SyncDeltaCursorHub.SyncDeltaEvent ev) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("cursor", ev.cursor());
        m.put("bucket", ev.bucket());
        m.put("key", ev.key());
        m.put("changeType", ev.changeType());
        m.put("sizeBytes", ev.sizeBytes());
        m.put("etag", ev.etag());
        m.put("occurredAt", ev.occurredAt().toString());
        return m;
    }

    private static Map<String, Object> versionToMap(ObjectVersionEntry v) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("versionId", v.versionId());
        m.put("latest", v.latest());
        m.put("deleteMarker", v.deleteMarker());
        m.put("sizeBytes", v.size());
        m.put("etag", v.etag() == null ? "" : v.etag().replace("\"", ""));
        m.put("lastModified", v.lastModified() != null ? v.lastModified().toInstant().toString() : "");
        return m;
    }

    private static Mono<ServerResponse> jsonError(HttpStatus status, String code, String msg) {
        return ServerResponse.status(status)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of("error", code, "message", msg == null ? code : msg));
    }

    private static String decodeSegment(String raw) {
        return URLDecoder.decode(raw, StandardCharsets.UTF_8);
    }

    private static String decodeKeyPath(String raw) {
        String[] parts = raw.split("/", -1);
        StringBuilder sb = new StringBuilder(raw.length());
        for (int i = 0; i < parts.length; i++) {
            if (i > 0) sb.append('/');
            sb.append(URLDecoder.decode(parts[i], StandardCharsets.UTF_8));
        }
        return sb.toString();
    }

    private static Flux<DataBuffer> sliceRangeStream(
            Flux<DataBuffer> content, long start, long endInclusive) {
        var position = new java.util.concurrent.atomic.AtomicLong(0L);
        return content.limitRate(4, 3).handle((buffer, sink) -> {
            long bufferStart = position.get();
            int readable = buffer.readableByteCount();
            long bufferEndExclusive = bufferStart + readable;
            try {
                if (bufferStart > endInclusive) {
                    sink.complete();
                    return;
                }
                if (bufferEndExclusive > start && bufferStart <= endInclusive) {
                    byte[] bufferBytes = new byte[readable];
                    buffer.read(bufferBytes);
                    int sliceStart = (int) Math.max(0L, start - bufferStart);
                    int sliceEndExclusive = (int) Math.min((long) readable, endInclusive - bufferStart + 1L);
                    byte[] rangeSlice = java.util.Arrays.copyOfRange(bufferBytes, sliceStart, sliceEndExclusive);
                    sink.next(org.springframework.core.io.buffer.DefaultDataBufferFactory.sharedInstance.wrap(rangeSlice));
                }
                if (bufferEndExclusive > endInclusive) {
                    sink.complete();
                }
            } finally {
                position.addAndGet(readable);
                DataBufferUtils.release(buffer);
            }
        });
    }

    private static final class UnauthorizedSyncException extends RuntimeException {}
}
