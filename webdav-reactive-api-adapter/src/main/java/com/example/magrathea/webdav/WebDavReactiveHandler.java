package com.example.magrathea.webdav;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.Region;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.reactive.repository.application.BucketAlreadyExistsException;
import com.example.magrathea.objectstore.reactive.repository.application.BucketNotFoundException;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.security.ObjectStoreApplicationAuthorizer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.BodyExtractors;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import works.magrathea.security.identity.AuthenticatedIdentity;

/**
 * Reactive WebDAV HTTP handler backed directly by {@link ReactiveBucketService},
 * {@link ReactiveObjectService}, and {@link ObjectStoreApplicationAuthorizer} (G10, ADR 0123).
 *
 * <p>Supported methods: {@code OPTIONS}, {@code PROPFIND} (Depth 0/1), {@code MKCOL},
 * {@code HEAD}, {@code GET} (including byte {@code Range}), {@code PUT} (streaming),
 * {@code DELETE}, {@code MOVE} (same-bucket single object), {@code LOCK}, and {@code UNLOCK}.</p>
 */
public final class WebDavReactiveHandler {

    public static final String INGRESS_CHANNEL = "webdav";
    private static final String ALLOWED_METHODS =
            "OPTIONS, PROPFIND, MKCOL, GET, HEAD, PUT, DELETE, MOVE, LOCK, UNLOCK";
    private static final MediaType XML_UTF8 = new MediaType("application", "xml", StandardCharsets.UTF_8);
    private static final DateTimeFormatter RFC_1123 = DateTimeFormatter.RFC_1123_DATE_TIME.withZone(ZoneOffset.UTC);
    private static final Pattern SECOND_TIMEOUT = Pattern.compile("Second-(\\d+)", Pattern.CASE_INSENSITIVE);
    private static final Pattern BYTE_RANGE = Pattern.compile("^bytes=(\\d*)-(\\d*)$");

    private final ReactiveBucketService bucketService;
    private final ReactiveObjectService objectService;
    private final ObjectStoreApplicationAuthorizer authorizer;
    private final WebDavAuthenticationSupport authSupport;
    private final WebDavPathMapper pathMapper;
    private final WebDavLockRegistry lockRegistry;

    public WebDavReactiveHandler(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            ObjectStoreApplicationAuthorizer authorizer,
            WebDavAuthenticationSupport authSupport,
            WebDavPathMapper pathMapper,
            WebDavLockRegistry lockRegistry) {
        this.bucketService = Objects.requireNonNull(bucketService, "bucketService must not be null");
        this.objectService = Objects.requireNonNull(objectService, "objectService must not be null");
        this.authorizer = Objects.requireNonNull(authorizer, "authorizer must not be null");
        this.authSupport = Objects.requireNonNull(authSupport, "authSupport must not be null");
        this.pathMapper = Objects.requireNonNull(pathMapper, "pathMapper must not be null");
        this.lockRegistry = Objects.requireNonNull(lockRegistry, "lockRegistry must not be null");
    }

    public Mono<ServerResponse> handle(ServerRequest request) {
        final WebDavPathMapper.WebDavTarget target;
        try {
            target = pathMapper.resolveRequestPath(request.uri().getRawPath());
        } catch (IllegalArgumentException ex) {
            return textError(HttpStatus.BAD_REQUEST, ex.getMessage());
        }

        return authSupport.authenticate(request)
                .flatMap(auth -> switch (auth.status()) {
                    case UNAUTHORIZED -> ServerResponse.status(HttpStatus.UNAUTHORIZED)
                            .header(HttpHeaders.WWW_AUTHENTICATE, authSupport.wwwAuthenticateChallenge())
                            .header("X-Magrathea-Auth-Reason", auth.reason() == null ? "UNAUTHORIZED" : auth.reason())
                            .contentType(MediaType.TEXT_PLAIN)
                            .bodyValue("WebDAV authentication required: " + auth.reason());
                    case SERVICE_UNAVAILABLE -> ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
                            .header(HttpHeaders.RETRY_AFTER, "1")
                            .header("X-Magrathea-Auth-Reason", auth.reason() == null ? "OVERLOADED" : auth.reason())
                            .contentType(MediaType.TEXT_PLAIN)
                            .bodyValue("WebDAV authentication overloaded: " + auth.reason());
                    case AUTHENTICATED -> dispatch(request, target, auth.identity())
                            .map(response -> response);
                })
                .onErrorResume(ObjectStoreApplicationAuthorizer.ObjectStoreAuthorizationDeniedException.class,
                        ex -> textError(HttpStatus.FORBIDDEN, ex.getMessage()))
                .onErrorResume(BucketNotFoundException.class,
                        ex -> textError(HttpStatus.NOT_FOUND, "Bucket not found: " + ex.getMessage()))
                .onErrorResume(BucketAlreadyExistsException.class,
                        ex -> textError(HttpStatus.METHOD_NOT_ALLOWED, "Collection already exists"));
    }

    private Mono<ServerResponse> dispatch(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget target,
            AuthenticatedIdentity identity) {
        String method = request.method().name().toUpperCase(Locale.ROOT);
        return switch (method) {
            case "OPTIONS" -> handleOptions(identity, target);
            case "PROPFIND" -> handlePropfind(request, target, identity);
            case "MKCOL" -> handleMkcol(target, identity);
            case "HEAD" -> handleHead(target, identity);
            case "GET" -> handleGet(request, target, identity);
            case "PUT" -> handlePut(request, target, identity);
            case "DELETE" -> handleDelete(request, target, identity);
            case "MOVE" -> handleMove(request, target, identity);
            case "LOCK" -> handleLock(request, target, identity);
            case "UNLOCK" -> handleUnlock(request, target, identity);
            default -> ServerResponse.status(HttpStatus.METHOD_NOT_ALLOWED)
                    .header(HttpHeaders.ALLOW, ALLOWED_METHODS)
                    .contentType(MediaType.TEXT_PLAIN)
                    .bodyValue("Unsupported WebDAV method: " + method);
        };
    }

    private Mono<ServerResponse> handleOptions(AuthenticatedIdentity identity, WebDavPathMapper.WebDavTarget target) {
        return ServerResponse.ok()
                .header("DAV", "1, 2")
                .header("MS-Author-Via", "DAV")
                .header(HttpHeaders.ALLOW, ALLOWED_METHODS)
                .header("X-Magrathea-WebDAV-Principal", identity.principalId().value())
                .build();
    }

    private Mono<ServerResponse> handlePropfind(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget target,
            AuthenticatedIdentity identity) {
        String depthHeader = request.headers().firstHeader("Depth");
        String depth = depthHeader == null || depthHeader.isBlank() ? "1" : depthHeader.trim().toLowerCase(Locale.ROOT);
        if ("infinity".equals(depth)) {
            return textError(HttpStatus.FORBIDDEN, "PROPFIND Depth: infinity is not permitted");
        }
        if (!"0".equals(depth) && !"1".equals(depth)) {
            return textError(HttpStatus.BAD_REQUEST, "Unsupported Depth header: " + depth);
        }
        boolean includeChildren = "1".equals(depth);

        return switch (target.kind()) {
            case ROOT -> guard(identity, "s3:ListAllMyBuckets", "", "", () ->
                    bucketService.findAllBuckets()
                            .collectList()
                            .flatMap(buckets -> {
                                StringBuilder xml = new StringBuilder();
                                xml.append("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n");
                                xml.append("<D:multistatus xmlns:D=\"DAV:\">\n");
                                appendCollectionResponse(xml, pathMapper.hrefFor("", "", true), Instant.now());
                                if (includeChildren) {
                                    for (Bucket b : buckets) {
                                        appendCollectionResponse(xml, pathMapper.hrefFor(b.name(), "", true), Instant.now());
                                    }
                                }
                                xml.append("</D:multistatus>\n");
                                return multiStatus(xml.toString());
                            }));
            case BUCKET -> guard(identity, "s3:ListBucket", target.bucket(), "", () ->
                    bucketService.findByName(target.bucket())
                            .switchIfEmpty(Mono.error(new BucketNotFoundException(target.bucket())))
                            .flatMap(bucket -> {
                                if (!includeChildren) {
                                    StringBuilder xml = new StringBuilder();
                                    xml.append("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n");
                                    xml.append("<D:multistatus xmlns:D=\"DAV:\">\n");
                                    appendCollectionResponse(xml, pathMapper.hrefFor(bucket.name(), "", true), Instant.now());
                                    xml.append("</D:multistatus>\n");
                                    return multiStatus(xml.toString());
                                }
                                return scanDirectPropfindChildrenPaged(bucket.name(), "", 10_000)
                                        .flatMap(children -> multiStatus(formatPropfindMultiStatus(
                                                bucket.name(), "", children.dirs(), children.files(), true)));
                            }));
            case OBJECT -> guard(identity, "s3:ListBucket", target.bucket(), target.key(), () ->
                    bucketService.findByName(target.bucket())
                            .switchIfEmpty(Mono.error(new BucketNotFoundException(target.bucket())))
                            .flatMap(bucket -> objectService.findByBucketAndKey(ObjectKey.of(target.bucket(), target.key()))
                                    .flatMap(obj -> guard(identity, "s3:GetObject", target.bucket(), target.key(), () -> {
                                        StringBuilder xml = new StringBuilder();
                                        xml.append("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n");
                                        xml.append("<D:multistatus xmlns:D=\"DAV:\">\n");
                                        appendObjectResponse(xml, pathMapper.hrefFor(target.bucket(), obj.key().key(), false), obj);
                                        xml.append("</D:multistatus>\n");
                                        return multiStatus(xml.toString());
                                    }))
                                    .switchIfEmpty(Mono.defer(() -> {
                                        String prefix = target.key().endsWith("/") ? target.key() : target.key() + "/";
                                        if (!includeChildren) {
                                            return objectService.findByBucketPage(
                                                    new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectListingPageQuery(
                                                        target.bucket(), prefix, "", 1, List.of(".magrathea-internal/")))
                                                .hasElements()
                                                .flatMap(exists -> Boolean.TRUE.equals(exists)
                                                    ? multiStatus(formatPropfindMultiStatus(
                                                        target.bucket(), prefix, Set.of(), Map.of(), false))
                                                    : textError(HttpStatus.NOT_FOUND, "Resource not found"));
                                        }
                                        return scanDirectPropfindChildrenPaged(target.bucket(), prefix, 10_000)
                                                .flatMap(children -> {
                                                    if (!children.hasAnyMatch()) {
                                                        return textError(HttpStatus.NOT_FOUND, "Resource not found");
                                                    }
                                                    return multiStatus(formatPropfindMultiStatus(
                                                            target.bucket(), prefix, children.dirs(), children.files(), true));
                                                });
                                    }))));
        };
    }

    private Mono<ServerResponse> handleMkcol(WebDavPathMapper.WebDavTarget target, AuthenticatedIdentity identity) {
        return switch (target.kind()) {
            case ROOT -> textError(HttpStatus.METHOD_NOT_ALLOWED, "Cannot MKCOL on WebDAV root");
            case BUCKET -> guard(identity, "s3:CreateBucket", target.bucket(), "", () -> {
                final Bucket bucket;
                try {
                    bucket = Bucket.create(Bucket.Id.generate(), target.bucket(), Region.US_EAST_1, StorageClass.STANDARD);
                } catch (IllegalArgumentException ex) {
                    return textError(HttpStatus.BAD_REQUEST, "Invalid bucket name: " + ex.getMessage());
                }
                return bucketService.createBucket(bucket)
                        .flatMap(result -> ServerResponse.status(HttpStatus.CREATED).build());
            });
            case OBJECT -> guard(identity, "s3:PutObject", target.bucket(), target.key(), () ->
                    bucketService.findByName(target.bucket())
                            .switchIfEmpty(Mono.error(new BucketNotFoundException(target.bucket())))
                            .flatMap(bucket -> {
                                String dirKey = target.key().endsWith("/") ? target.key() : target.key() + "/";
                                ObjectKey objectKey = ObjectKey.of(target.bucket(), dirKey);
                                return objectService.findByBucketAndKey(objectKey)
                                        .flatMap(existing -> textError(HttpStatus.METHOD_NOT_ALLOWED, "Collection already exists"))
                                        .switchIfEmpty(Mono.defer(() -> objectService.saveObjectWithContent(
                                                        objectKey,
                                                        StorageClass.STANDARD.name(),
                                                        ObjectChecksum.of(Set.of()),
                                                        null,
                                                        "application/x-directory",
                                                        0L,
                                                        Map.of("webdav-collection", "true"),
                                                        Flux.empty())
                                                .flatMap(saved -> ServerResponse.status(HttpStatus.CREATED).build())));
                            })
                            .onErrorResume(BucketNotFoundException.class,
                                    ex -> textError(HttpStatus.CONFLICT, "Parent bucket does not exist")));
        };
    }

    private Mono<ServerResponse> handleHead(WebDavPathMapper.WebDavTarget target, AuthenticatedIdentity identity) {
        if (target.kind() == WebDavPathMapper.Kind.ROOT) {
            return guard(identity, "s3:ListAllMyBuckets", "", "", () -> ServerResponse.ok().build());
        }
        if (target.kind() == WebDavPathMapper.Kind.BUCKET) {
            return guard(identity, "s3:ListBucket", target.bucket(), "", () ->
                    bucketService.findByName(target.bucket())
                            .flatMap(b -> ServerResponse.ok().build())
                            .switchIfEmpty(ServerResponse.notFound().build()));
        }
        return guard(identity, "s3:GetObject", target.bucket(), target.key(), () ->
                objectService.getObject(ObjectKey.of(target.bucket(), target.key()))
                        .flatMap(obj -> {
                            ServerResponse.BodyBuilder builder = ServerResponse.ok()
                                    .header(HttpHeaders.ACCEPT_RANGES, "bytes")
                                    .contentLength(obj.size());
                            applyObjectHeaders(builder, obj);
                            return builder.build();
                        })
                        .switchIfEmpty(ServerResponse.notFound().build()));
    }

    private Mono<ServerResponse> handleGet(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget target,
            AuthenticatedIdentity identity) {
        if (target.kind() != WebDavPathMapper.Kind.OBJECT) {
            return textError(HttpStatus.METHOD_NOT_ALLOWED, "GET is supported only on object resources; use PROPFIND on collections");
        }
        return guard(identity, "s3:GetObject", target.bucket(), target.key(), () ->
                objectService.getIntegrityVerifiedObjectWithContent(ObjectKey.of(target.bucket(), target.key()))
                        .flatMap(owc -> {
                            S3Object obj = owc.object();
                            long totalSize = obj.size();
                            String rangeHeader = request.headers().firstHeader(HttpHeaders.RANGE);
                            if (rangeHeader != null && !rangeHeader.isBlank()) {
                                ByteRange parsed = parseByteRange(rangeHeader.trim(), totalSize);
                                if (parsed == null) {
                                    return owc.content()
                                            .doOnNext(DataBufferUtils::release)
                                            .then(ServerResponse.status(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE)
                                                    .header(HttpHeaders.CONTENT_RANGE, "bytes */" + totalSize)
                                                    .build());
                                }
                                long sliceLen = parsed.endInclusive() - parsed.start() + 1;
                                Flux<DataBuffer> sliced = sliceFlux(owc.content(), parsed.start(), parsed.endInclusive());
                                ServerResponse.BodyBuilder builder = ServerResponse.status(HttpStatus.PARTIAL_CONTENT)
                                        .header(HttpHeaders.ACCEPT_RANGES, "bytes")
                                        .header(HttpHeaders.CONTENT_RANGE,
                                                "bytes " + parsed.start() + "-" + parsed.endInclusive() + "/" + totalSize)
                                        .contentLength(sliceLen);
                                applyObjectHeaders(builder, obj);
                                return builder.body(sliced, DataBuffer.class);
                            }
                            ServerResponse.BodyBuilder builder = ServerResponse.ok()
                                    .header(HttpHeaders.ACCEPT_RANGES, "bytes")
                                    .contentLength(totalSize);
                            applyObjectHeaders(builder, obj);
                            return builder.body(owc.content(), DataBuffer.class);
                        })
                        .switchIfEmpty(ServerResponse.notFound().build()));
    }

    private Mono<ServerResponse> handlePut(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget target,
            AuthenticatedIdentity identity) {
        if (target.kind() != WebDavPathMapper.Kind.OBJECT || target.trailingSlash()) {
            return textError(HttpStatus.METHOD_NOT_ALLOWED, "PUT requires an object resource path");
        }
        return guard(identity, "s3:PutObject", target.bucket(), target.key(), () -> {
            String lockHeader = firstNonBlank(
                    request.headers().firstHeader("If"),
                    request.headers().firstHeader("Lock-Token"));
            if (!lockRegistry.isWriteAllowed(target.bucket(), target.key(), lockHeader)) {
                return textError(HttpStatus.LOCKED, "Resource is locked; supply a matching Lock-Token in the If header");
            }
            return bucketService.findByName(target.bucket())
                    .switchIfEmpty(Mono.error(new BucketNotFoundException(target.bucket())))
                    .flatMap(bucket -> {
                        ObjectKey objectKey = ObjectKey.of(target.bucket(), target.key());
                        return objectService.findByBucketAndKey(objectKey)
                                .map(existing -> true)
                                .defaultIfEmpty(false)
                                .flatMap(existedBefore -> {
                                    long declaredLength = request.headers().contentLength().orElse(-1L);
                                    String contentType = request.headers().contentType()
                                            .map(MediaType::toString)
                                            .orElse(MediaType.APPLICATION_OCTET_STREAM_VALUE);
                                    Map<String, String> metadata = extractUserMetadata(request.headers().asHttpHeaders());
                                    Flux<DataBuffer> body = request.body(BodyExtractors.toDataBuffers());
                                    return objectService.saveObjectWithContent(
                                                    objectKey,
                                                    StorageClass.STANDARD.name(),
                                                    ObjectChecksum.of(Set.of()),
                                                    null,
                                                    contentType,
                                                    Math.max(0L, declaredLength),
                                                    metadata,
                                                    body)
                                            .flatMap(result -> {
                                                HttpStatus status = existedBefore ? HttpStatus.NO_CONTENT : HttpStatus.CREATED;
                                                ServerResponse.BodyBuilder builder = ServerResponse.status(status);
                                                S3Object saved = result.aggregate();
                                                if (saved != null && saved.etag() != null && !saved.etag().isBlank()) {
                                                    builder.header(HttpHeaders.ETAG, formatEtag(saved.etag()));
                                                }
                                                return builder.build();
                                            });
                                });
                    })
                    .onErrorResume(BucketNotFoundException.class,
                            ex -> textError(HttpStatus.CONFLICT, "Target bucket does not exist"));
        });
    }

    private Mono<ServerResponse> handleDelete(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget target,
            AuthenticatedIdentity identity) {
        if (target.kind() == WebDavPathMapper.Kind.ROOT) {
            return textError(HttpStatus.METHOD_NOT_ALLOWED, "Cannot DELETE WebDAV root");
        }
        if (target.kind() == WebDavPathMapper.Kind.BUCKET) {
            return guard(identity, "s3:DeleteBucket", target.bucket(), "", () ->
                    bucketService.findByName(target.bucket())
                            .switchIfEmpty(Mono.error(new BucketNotFoundException(target.bucket())))
                            .flatMap(bucket -> objectService.hasObjectsInBucket(bucket.name())
                                    .flatMap(hasObjects -> {
                                        if (Boolean.TRUE.equals(hasObjects)) {
                                            return textError(HttpStatus.CONFLICT, "Bucket collection is not empty");
                                        }
                                        return bucketService.deleteBucket(bucket)
                                                .then(ServerResponse.noContent().build());
                                    })));
        }
        return guard(identity, "s3:DeleteObject", target.bucket(), target.key(), () -> {
            String lockHeader = firstNonBlank(
                    request.headers().firstHeader("If"),
                    request.headers().firstHeader("Lock-Token"));
            if (!lockRegistry.isWriteAllowed(target.bucket(), target.key(), lockHeader)) {
                return textError(HttpStatus.LOCKED, "Resource is locked");
            }
            ObjectKey exactKey = ObjectKey.of(target.bucket(), target.key());
            return objectService.findByBucketAndKey(exactKey)
                    .flatMap(existing -> objectService.deleteObject(existing)
                            .then(ServerResponse.noContent().build()))
                    .switchIfEmpty(Mono.defer(() -> {
                        String dirPrefix = target.key().endsWith("/") ? target.key() : target.key() + "/";
                        return objectService.findByBucket(target.bucket())
                                .filter(o -> o.key().key().equals(dirPrefix) || o.key().key().startsWith(dirPrefix))
                                .collectList()
                                .flatMap(matches -> {
                                    if (matches.isEmpty()) {
                                        return ServerResponse.notFound().build();
                                    }
                                    boolean hasChildren = matches.stream()
                                            .anyMatch(o -> !o.key().key().equals(dirPrefix));
                                    if (hasChildren) {
                                        return textError(HttpStatus.CONFLICT,
                                                "Non-empty prefix deletion is not supported atomically");
                                    }
                                    return objectService.deleteObject(matches.get(0))
                                            .then(ServerResponse.noContent().build());
                                });
                    }));
        });
    }

    private Mono<ServerResponse> handleMove(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget source,
            AuthenticatedIdentity identity) {
        if (source.kind() != WebDavPathMapper.Kind.OBJECT) {
            return textError(HttpStatus.NOT_IMPLEMENTED, "Collection or bucket MOVE is not supported");
        }
        String destinationHeader = request.headers().firstHeader("Destination");
        final WebDavPathMapper.WebDavTarget destination;
        try {
            destination = pathMapper.resolveDestinationHeader(destinationHeader);
        } catch (IllegalArgumentException ex) {
            return textError(HttpStatus.BAD_REQUEST, ex.getMessage());
        }
        if (destination.kind() != WebDavPathMapper.Kind.OBJECT || destination.trailingSlash()) {
            return textError(HttpStatus.CONFLICT, "MOVE destination must be an object path");
        }
        if (!source.bucket().equals(destination.bucket())) {
            return textError(HttpStatus.CONFLICT, "Cross-bucket MOVE is not supported as an atomic rename");
        }
        if (source.key().equals(destination.key())) {
            return textError(HttpStatus.FORBIDDEN, "Source and destination are identical");
        }
        boolean overwrite = !"F".equalsIgnoreCase(
                Objects.requireNonNullElse(request.headers().firstHeader("Overwrite"), "T").trim());

        String lockHeader = firstNonBlank(
                request.headers().firstHeader("If"),
                request.headers().firstHeader("Lock-Token"));

        return guard(identity, "s3:GetObject", source.bucket(), source.key(), () ->
                guard(identity, "s3:DeleteObject", source.bucket(), source.key(), () ->
                        guard(identity, "s3:PutObject", destination.bucket(), destination.key(), () -> {
                            if (!lockRegistry.isWriteAllowed(source.bucket(), source.key(), lockHeader)
                                    || !lockRegistry.isWriteAllowed(destination.bucket(), destination.key(), lockHeader)) {
                                return textError(HttpStatus.LOCKED, "Source or destination resource is locked");
                            }
                            ObjectKey srcKey = ObjectKey.of(source.bucket(), source.key());
                            ObjectKey dstKey = ObjectKey.of(destination.bucket(), destination.key());
                            return objectService.findByBucketAndKey(srcKey)
                                    .flatMap(srcObj -> objectService.findByBucketAndKey(dstKey)
                                            .map(existing -> true)
                                            .defaultIfEmpty(false)
                                            .flatMap(destExists -> {
                                                if (destExists && !overwrite) {
                                                    return textError(HttpStatus.PRECONDITION_FAILED,
                                                            "Destination exists and Overwrite is F");
                                                }
                                                Flux<DataBuffer> content = objectService.getContent(srcKey);
                                                return objectService.saveObjectWithContent(
                                                                dstKey,
                                                                srcObj.storageClass() == null
                                                                        ? StorageClass.STANDARD.name()
                                                                        : srcObj.storageClass(),
                                                                ObjectChecksum.of(Set.of()),
                                                                null,
                                                                MediaType.APPLICATION_OCTET_STREAM_VALUE,
                                                                srcObj.size(),
                                                                srcObj.userMetadata(),
                                                                content)
                                                        .then(objectService.deleteObject(srcObj))
                                                        .then(ServerResponse.status(destExists
                                                                ? HttpStatus.NO_CONTENT
                                                                : HttpStatus.CREATED).build());
                                            }))
                                    .switchIfEmpty(Mono.defer(() -> {
                                        String prefix = source.key().endsWith("/") ? source.key() : source.key() + "/";
                                        return objectService.findByBucket(source.bucket())
                                                .filter(o -> o.key().key().startsWith(prefix))
                                                .hasElements()
                                                .flatMap(isPrefix -> Boolean.TRUE.equals(isPrefix)
                                                        ? textError(HttpStatus.NOT_IMPLEMENTED,
                                                                "Recursive directory MOVE is not supported atomically on S3")
                                                        : ServerResponse.notFound().build());
                                    }));
                        })));
    }

    private Mono<ServerResponse> handleLock(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget target,
            AuthenticatedIdentity identity) {
        if (target.kind() != WebDavPathMapper.Kind.OBJECT) {
            return textError(HttpStatus.NOT_IMPLEMENTED, "LOCK is supported on object resources only");
        }
        return guard(identity, "s3:PutObject", target.bucket(), target.key(), () -> {
            Duration requestedTtl = parseTimeoutHeader(request.headers().firstHeader("Timeout"));
            WebDavLockRegistry.LockAcquireResult result = lockRegistry.acquire(
                    target.bucket(),
                    target.key(),
                    identity.principalId().value(),
                    requestedTtl);
            return switch (result.status()) {
                case CONFLICT -> textError(HttpStatus.LOCKED, "Resource is already locked");
                case CAPACITY_EXCEEDED -> textError(HttpStatus.INSUFFICIENT_STORAGE, "Lock table capacity reached");
                case ACQUIRED -> {
                    WebDavLockRegistry.LockEntry entry = result.entry();
                    long seconds = Math.max(1L, Duration.between(entry.acquiredAt(), entry.expiresAt()).getSeconds());
                    String xml = "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n"
                            + "<D:prop xmlns:D=\"DAV:\">\n"
                            + "  <D:lockdiscovery>\n"
                            + "    <D:activelock>\n"
                            + "      <D:locktype><D:write/></D:locktype>\n"
                            + "      <D:lockscope><D:exclusive/></D:lockscope>\n"
                            + "      <D:depth>0</D:depth>\n"
                            + "      <D:owner>" + escapeXml(entry.owner()) + "</D:owner>\n"
                            + "      <D:timeout>Second-" + seconds + "</D:timeout>\n"
                            + "      <D:locktoken><D:href>" + escapeXml(entry.token()) + "</D:href></D:locktoken>\n"
                            + "    </D:activelock>\n"
                            + "  </D:lockdiscovery>\n"
                            + "</D:prop>\n";
                    yield ServerResponse.ok()
                            .contentType(XML_UTF8)
                            .header("Lock-Token", "<" + entry.token() + ">")
                            .bodyValue(xml);
                }
            };
        });
    }

    private Mono<ServerResponse> handleUnlock(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget target,
            AuthenticatedIdentity identity) {
        if (target.kind() != WebDavPathMapper.Kind.OBJECT) {
            return textError(HttpStatus.NOT_IMPLEMENTED, "UNLOCK is supported on object resources only");
        }
        return guard(identity, "s3:PutObject", target.bucket(), target.key(), () -> {
            String tokenHeader = request.headers().firstHeader("Lock-Token");
            WebDavLockRegistry.ReleaseResult releaseResult = lockRegistry.release(
                    target.bucket(),
                    target.key(),
                    tokenHeader);
            return switch (releaseResult) {
                case RELEASED -> ServerResponse.noContent().build();
                case NOT_LOCKED, TOKEN_MISMATCH -> textError(HttpStatus.CONFLICT, "Lock token does not match an active lock");
            };
        });
    }

    private Mono<ServerResponse> guard(
            AuthenticatedIdentity identity,
            String action,
            String bucket,
            String key,
            java.util.function.Supplier<Mono<ServerResponse>> supplier) {
        return authorizer.guardOperation(
                identity,
                new ObjectStoreApplicationAuthorizer.Target(bucket, key, null, INGRESS_CHANNEL),
                action,
                supplier);
    }

    private record PropfindChildren(Set<String> dirs, Map<String, S3Object> files, boolean hasAnyMatch) {}

    private Mono<PropfindChildren> scanDirectPropfindChildrenPaged(String bucket, String prefix, int maxChildren) {
        return Mono.defer(() -> {
            Set<String> childDirs = new TreeSet<>();
            Map<String, S3Object> childFiles = new TreeMap<>();
            List<String> excludedPrefixes = new java.util.ArrayList<>();
            excludedPrefixes.add(".magrathea-internal/");
            boolean[] sawAny = new boolean[]{false};
            return collectPropfindPage(bucket, prefix, "", 256, maxChildren, excludedPrefixes, childDirs, childFiles, sawAny)
                .then(Mono.fromSupplier(() -> new PropfindChildren(childDirs, childFiles, sawAny[0])));
        });
    }

    private Mono<Void> collectPropfindPage(
            String bucket,
            String prefix,
            String afterKey,
            int pageSize,
            int maxChildren,
            List<String> excludedPrefixes,
            Set<String> childDirs,
            Map<String, S3Object> childFiles,
            boolean[] sawAny) {
        return objectService.findByBucketPage(
                new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectListingPageQuery(
                    bucket, prefix, afterKey, pageSize, excludedPrefixes))
            .collectList()
            .flatMap(batch -> {
                if (batch.isEmpty()) {
                    return Mono.empty();
                }
                sawAny[0] = true;
                String lastKey = afterKey;
                boolean newDirAdded = false;
                for (S3Object obj : batch) {
                    String key = obj.key().key();
                    lastKey = key;
                    if (!prefix.isEmpty() && !key.startsWith(prefix)) {
                        continue;
                    }
                    String relative = key.substring(prefix.length());
                    if (relative.isEmpty()) {
                        continue;
                    }
                    int slash = relative.indexOf('/');
                    if (slash >= 0) {
                        String dirName = relative.substring(0, slash);
                        String dirPrefix = prefix + dirName + "/";
                        if (!dirName.isEmpty() && childDirs.add(dirPrefix)) {
                            excludedPrefixes.add(dirPrefix);
                            newDirAdded = true;
                        }
                    } else {
                        childFiles.put(key, obj);
                    }
                }
                if (childDirs.size() + childFiles.size() >= maxChildren || (batch.size() < pageSize && !newDirAdded)) {
                    return Mono.empty();
                }
                return collectPropfindPage(
                    bucket, prefix, lastKey, pageSize, maxChildren, excludedPrefixes, childDirs, childFiles, sawAny);
            });
    }

    private String formatPropfindMultiStatus(
            String bucket,
            String prefix,
            Set<String> childDirs,
            Map<String, S3Object> childFiles,
            boolean includeChildren) {
        StringBuilder xml = new StringBuilder();
        xml.append("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n");
        xml.append("<D:multistatus xmlns:D=\"DAV:\">\n");
        appendCollectionResponse(xml, pathMapper.hrefFor(bucket, prefix, true), Instant.now());
        if (includeChildren) {
            for (String dirKey : childDirs) {
                appendCollectionResponse(xml, pathMapper.hrefFor(bucket, dirKey, true), Instant.now());
            }
            for (S3Object file : childFiles.values()) {
                appendObjectResponse(xml, pathMapper.hrefFor(bucket, file.key().key(), false), file);
            }
        }
        xml.append("</D:multistatus>\n");
        return xml.toString();
    }

    private String buildPrefixMultiStatus(
            String bucket,
            String prefix,
            List<S3Object> objects,
            boolean includeChildren) {
        StringBuilder xml = new StringBuilder();
        xml.append("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n");
        xml.append("<D:multistatus xmlns:D=\"DAV:\">\n");
        appendCollectionResponse(xml, pathMapper.hrefFor(bucket, prefix, true), Instant.now());
        if (includeChildren) {
            Set<String> childDirs = new TreeSet<>();
            Map<String, S3Object> childFiles = new TreeMap<>();
            for (S3Object obj : objects) {
                String key = obj.key().key();
                if (!prefix.isEmpty() && !key.startsWith(prefix)) {
                    continue;
                }
                String relative = key.substring(prefix.length());
                if (relative.isEmpty()) {
                    continue;
                }
                int slash = relative.indexOf('/');
                if (slash >= 0) {
                    String dirName = relative.substring(0, slash);
                    if (!dirName.isEmpty()) {
                        childDirs.add(prefix + dirName + "/");
                    }
                } else {
                    childFiles.put(key, obj);
                }
            }
            for (String dirKey : childDirs) {
                appendCollectionResponse(xml, pathMapper.hrefFor(bucket, dirKey, true), Instant.now());
            }
            for (S3Object file : childFiles.values()) {
                appendObjectResponse(xml, pathMapper.hrefFor(bucket, file.key().key(), false), file);
            }
        }
        xml.append("</D:multistatus>\n");
        return xml.toString();
    }

    private static void appendCollectionResponse(StringBuilder xml, String href, Instant modifiedAt) {
        xml.append("  <D:response>\n");
        xml.append("    <D:href>").append(escapeXml(href)).append("</D:href>\n");
        xml.append("    <D:propstat>\n");
        xml.append("      <D:prop>\n");
        xml.append("        <D:resourcetype><D:collection/></D:resourcetype>\n");
        xml.append("        <D:getlastmodified>").append(RFC_1123.format(modifiedAt)).append("</D:getlastmodified>\n");
        xml.append("      </D:prop>\n");
        xml.append("      <D:status>HTTP/1.1 200 OK</D:status>\n");
        xml.append("    </D:propstat>\n");
        xml.append("  </D:response>\n");
    }

    private static void appendObjectResponse(StringBuilder xml, String href, S3Object obj) {
        xml.append("  <D:response>\n");
        xml.append("    <D:href>").append(escapeXml(href)).append("</D:href>\n");
        xml.append("    <D:propstat>\n");
        xml.append("      <D:prop>\n");
        xml.append("        <D:resourcetype/>\n");
        xml.append("        <D:getcontentlength>").append(obj.size()).append("</D:getcontentlength>\n");
        if (obj.etag() != null && !obj.etag().isBlank()) {
            xml.append("        <D:getetag>").append(escapeXml(formatEtag(obj.etag()))).append("</D:getetag>\n");
        }
        xml.append("        <D:getlastmodified>")
                .append(RFC_1123.format(obj.createdAt().toInstant()))
                .append("</D:getlastmodified>\n");
        xml.append("      </D:prop>\n");
        xml.append("      <D:status>HTTP/1.1 200 OK</D:status>\n");
        xml.append("    </D:propstat>\n");
        xml.append("  </D:response>\n");
    }

    private static void applyObjectHeaders(ServerResponse.BodyBuilder builder, S3Object obj) {
        if (obj.etag() != null && !obj.etag().isBlank()) {
            builder.header(HttpHeaders.ETAG, formatEtag(obj.etag()));
        }
        builder.header(HttpHeaders.LAST_MODIFIED, RFC_1123.format(obj.createdAt().toInstant()));
        for (Map.Entry<String, String> entry : obj.userMetadata().entrySet()) {
            String key = entry.getKey();
            String headerName = key.toLowerCase(Locale.ROOT).startsWith("x-amz-meta-")
                    ? key
                    : "x-amz-meta-" + key;
            builder.header(headerName, entry.getValue());
        }
    }

    private static Map<String, String> extractUserMetadata(HttpHeaders headers) {
        Map<String, String> metadata = new LinkedHashMap<>();
        headers.forEach((name, values) -> {
            if (name.toLowerCase(Locale.ROOT).startsWith("x-amz-meta-") && values != null && !values.isEmpty()) {
                metadata.put(name.toLowerCase(Locale.ROOT), String.join(",", values));
            }
        });
        return metadata;
    }

    private static Flux<DataBuffer> sliceFlux(Flux<DataBuffer> source, long start, long endInclusive) {
        AtomicLong offset = new AtomicLong(0L);
        return source.handle((buffer, sink) -> {
            int readable = buffer.readableByteCount();
            long bufStart = offset.getAndAdd(readable);
            long bufEndExclusive = bufStart + readable;
            long sliceStart = Math.max(start, bufStart);
            long sliceEndExclusive = Math.min(endInclusive + 1, bufEndExclusive);
            try {
                if (sliceStart < sliceEndExclusive) {
                    int relStart = (int) (sliceStart - bufStart);
                    int len = (int) (sliceEndExclusive - sliceStart);
                    byte[] copy = new byte[len];
                    buffer.readPosition(buffer.readPosition() + relStart);
                    buffer.read(copy);
                    sink.next(DefaultDataBufferFactory.sharedInstance.wrap(copy));
                }
            } finally {
                DataBufferUtils.release(buffer);
            }
        });
    }

    private static ByteRange parseByteRange(String header, long totalSize) {
        if (totalSize <= 0) {
            return null;
        }
        Matcher matcher = BYTE_RANGE.matcher(header);
        if (!matcher.matches()) {
            return null;
        }
        String startStr = matcher.group(1);
        String endStr = matcher.group(2);
        if (startStr.isEmpty() && endStr.isEmpty()) {
            return null;
        }
        long start;
        long end;
        if (startStr.isEmpty()) {
            long suffix = Long.parseLong(endStr);
            if (suffix <= 0) {
                return null;
            }
            start = Math.max(0L, totalSize - suffix);
            end = totalSize - 1;
        } else {
            start = Long.parseLong(startStr);
            end = endStr.isEmpty() ? totalSize - 1 : Math.min(Long.parseLong(endStr), totalSize - 1);
        }
        if (start < 0 || start >= totalSize || end < start) {
            return null;
        }
        return new ByteRange(start, end);
    }

    private static Duration parseTimeoutHeader(String timeoutHeader) {
        if (timeoutHeader == null || timeoutHeader.isBlank()) {
            return null;
        }
        Matcher matcher = SECOND_TIMEOUT.matcher(timeoutHeader);
        if (matcher.find()) {
            try {
                long seconds = Long.parseLong(matcher.group(1));
                if (seconds > 0) {
                    return Duration.ofSeconds(seconds);
                }
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return null;
    }

    private static Mono<ServerResponse> multiStatus(String xml) {
        return ServerResponse.status(HttpStatus.MULTI_STATUS)
                .contentType(XML_UTF8)
                .bodyValue(xml);
    }

    private static Mono<ServerResponse> textError(HttpStatus status, String message) {
        return ServerResponse.status(status)
                .contentType(MediaType.TEXT_PLAIN)
                .bodyValue(message == null ? status.getReasonPhrase() : message);
    }

    private static String firstNonBlank(String a, String b) {
        if (a != null && !a.isBlank()) {
            return a;
        }
        return b;
    }

    private static String formatEtag(String raw) {
        if (raw.startsWith("\"") && raw.endsWith("\"")) {
            return raw;
        }
        return "\"" + raw + "\"";
    }

    private static String escapeXml(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&apos;");
    }

    private record ByteRange(long start, long endInclusive) {
    }
}
