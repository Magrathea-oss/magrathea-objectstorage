package com.example.magrathea.webdav;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.LegalHold;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.Region;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.reactive.repository.application.BucketAlreadyExistsException;
import com.example.magrathea.objectstore.reactive.repository.application.BucketNotFoundException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectWritePreconditionFailedException;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectListingPageQuery;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.xml.parsers.DocumentBuilderFactory;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.BodyExtractors;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import works.magrathea.security.identity.AuthenticatedIdentity;
import works.magrathea.security.ports.AuthorizationDecisionPort;

/**
 * Pure peer WebDAV HTTP inbound adapter backed exclusively by {@link ReactiveBucketService},
 * {@link ReactiveObjectService}, and {@link ObjectStoreAuthorizerPort} from
 * {@code object-store-reactive-application}.
 *
 * <p>Every WebDAV verb maps strictly 1-to-1 to an S3 counterpart operation:
 * <ul>
 *   <li>{@code OPTIONS} &rarr; service capability discovery</li>
 *   <li>{@code PROPFIND} &rarr; S3 {@code ListBuckets}, {@code ListObjectsV2} (cursor-paginated), {@code HeadObject}</li>
 *   <li>{@code PROPPATCH} &rarr; S3 {@code CopyObject (MetadataDirective=REPLACE)} on {@code x-amz-meta-dav-*}</li>
 *   <li>{@code MKCOL} &rarr; S3 {@code CreateBucket} or 0-byte directory marker {@code PutObject("dir/")}</li>
 *   <li>{@code HEAD} &rarr; S3 {@code HeadBucket} / {@code HeadObject}</li>
 *   <li>{@code GET} / {@code Range GET} &rarr; S3 {@code GetObject} / {@code O(1)} {@code GetObject(Range)}</li>
 *   <li>{@code PUT} &rarr; S3 {@code PutObject} (with {@code If-None-Match} / {@code If-Match} CAS)</li>
 *   <li>{@code COPY} &rarr; S3 {@code CopyObject}</li>
 *   <li>{@code MOVE} &rarr; S3 zero-copy {@code moveObject} (single object &amp; bounded cursor-paginated prefix)</li>
 *   <li>{@code DELETE} &rarr; S3 {@code DeleteBucket} / {@code DeleteObject} (single &amp; bounded prefix)</li>
 *   <li>{@code LOCK} / {@code UNLOCK} &rarr; cooperative S3 metadata lease ({@code x-amz-meta-magrathea-lock-*}) while honoring regulatory S3 WORM {@code LegalHold} &amp; {@code Retention} read-only</li>
 * </ul>
 */
public final class WebDavReactiveHandler {

    public static final String INGRESS_CHANNEL = "webdav";
    private static final String DAV_PROP_META_PREFIX = "x-amz-meta-dav-";
    private static final String LOCK_TOKEN_META = "x-amz-meta-magrathea-lock-token";
    private static final String LOCK_OWNER_META = "x-amz-meta-magrathea-lock-owner";
    private static final String LOCK_EXPIRES_META = "x-amz-meta-magrathea-lock-expires-at";
    private static final String ALLOWED_METHODS =
            "OPTIONS, PROPFIND, PROPPATCH, MKCOL, GET, HEAD, PUT, COPY, MOVE, DELETE, LOCK, UNLOCK";
    private static final MediaType XML_UTF8 = new MediaType("application", "xml", StandardCharsets.UTF_8);
    private static final DateTimeFormatter RFC_1123 = DateTimeFormatter.RFC_1123_DATE_TIME.withZone(ZoneOffset.UTC);
    private static final Pattern SECOND_TIMEOUT = Pattern.compile("Second-(\\d+)", Pattern.CASE_INSENSITIVE);
    private static final Pattern BYTE_RANGE = Pattern.compile("^bytes=(\\d*)-(\\d*)$");

    private final ReactiveBucketService bucketService;
    private final ReactiveObjectService objectService;
    private final AuthorizationDecisionPort<Map<String, String>, String> authorizer;
    private final WebDavAuthenticationSupport authSupport;
    private final WebDavPathMapper pathMapper;
    private final WebDavProperties properties;

    public WebDavReactiveHandler(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            AuthorizationDecisionPort<Map<String, String>, String> authorizer,
            WebDavAuthenticationSupport authSupport,
            WebDavPathMapper pathMapper,
            WebDavProperties properties) {
        this.bucketService = Objects.requireNonNull(bucketService, "bucketService must not be null");
        this.objectService = Objects.requireNonNull(objectService, "objectService must not be null");
        this.authorizer = Objects.requireNonNull(authorizer, "authorizer must not be null");
        this.authSupport = Objects.requireNonNull(authSupport, "authSupport must not be null");
        this.pathMapper = Objects.requireNonNull(pathMapper, "pathMapper must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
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
                    case AUTHENTICATED -> dispatch(request, target, auth.identity());
                })
                .onErrorResume(WebDavAuthorizationDeniedException.class,
                        ex -> textError(HttpStatus.FORBIDDEN, ex.getMessage()))
                .onErrorResume(BucketNotFoundException.class,
                        ex -> textError(HttpStatus.NOT_FOUND, "Bucket not found: " + ex.getMessage()))
                .onErrorResume(BucketAlreadyExistsException.class,
                        ex -> textError(HttpStatus.METHOD_NOT_ALLOWED, "Collection already exists"))
                .onErrorResume(ObjectWritePreconditionFailedException.class,
                        ex -> textError(HttpStatus.PRECONDITION_FAILED, ex.getMessage()));
    }

    private Mono<ServerResponse> dispatch(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget target,
            AuthenticatedIdentity identity) {
        String method = request.method().name().toUpperCase(Locale.ROOT);
        return switch (method) {
            case "OPTIONS" -> handleOptions(identity);
            case "PROPFIND" -> handlePropfind(request, target, identity);
            case "PROPPATCH" -> handleProppatch(request, target, identity);
            case "MKCOL" -> handleMkcol(target, identity);
            case "HEAD" -> handleHead(target, identity);
            case "GET" -> handleGet(request, target, identity);
            case "PUT" -> handlePut(request, target, identity);
            case "COPY" -> handleCopy(request, target, identity);
            case "MOVE" -> handleMove(request, target, identity);
            case "DELETE" -> handleDelete(request, target, identity);
            case "LOCK" -> handleLock(request, target, identity);
            case "UNLOCK" -> handleUnlock(request, target, identity);
            default -> ServerResponse.status(HttpStatus.METHOD_NOT_ALLOWED)
                    .header(HttpHeaders.ALLOW, ALLOWED_METHODS)
                    .contentType(MediaType.TEXT_PLAIN)
                    .bodyValue("Unsupported WebDAV method: " + method);
        };
    }

    private Mono<ServerResponse> handleOptions(AuthenticatedIdentity identity) {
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
                            .flatMap(bucket -> {
                                if (!target.trailingSlash()) {
                                    return objectService.findByBucketAndKey(ObjectKey.of(target.bucket(), target.key()))
                                            .flatMap(obj -> guard(identity, "s3:GetObject", target.bucket(), target.key(), () -> {
                                                StringBuilder xml = new StringBuilder();
                                                xml.append("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n");
                                                xml.append("<D:multistatus xmlns:D=\"DAV:\">\n");
                                                appendObjectResponse(xml, pathMapper.hrefFor(target.bucket(), obj.key().key(), false), obj);
                                                xml.append("</D:multistatus>\n");
                                                return multiStatus(xml.toString());
                                            }))
                                            .switchIfEmpty(Mono.defer(() -> propfindCollectionPrefix(
                                                    target.bucket(), target.key() + "/", includeChildren)));
                                }
                                String prefix = target.key().endsWith("/") ? target.key() : target.key() + "/";
                                return propfindCollectionPrefix(target.bucket(), prefix, includeChildren);
                            }));
        };
    }

    private Mono<ServerResponse> propfindCollectionPrefix(
            String bucket, String prefix, boolean includeChildren) {
        if (!includeChildren) {
            return objectService.findByBucketPage(
                            new S3ObjectListingPageQuery(bucket, prefix, "", 1, List.of(".magrathea-internal/")))
                    .hasElements()
                    .flatMap(exists -> Boolean.TRUE.equals(exists)
                            ? multiStatus(formatPropfindMultiStatus(bucket, prefix, Set.of(), Map.of(), false))
                            : textError(HttpStatus.NOT_FOUND, "Resource not found"));
        }
        return scanDirectPropfindChildrenPaged(bucket, prefix, 10_000)
                .flatMap(children -> {
                    if (!children.hasAnyMatch()) {
                        return textError(HttpStatus.NOT_FOUND, "Resource not found");
                    }
                    return multiStatus(formatPropfindMultiStatus(
                            bucket, prefix, children.dirs(), children.files(), true));
                });
    }

    private Mono<ServerResponse> handleProppatch(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget target,
            AuthenticatedIdentity identity) {
        if (target.kind() != WebDavPathMapper.Kind.OBJECT) {
            return textError(HttpStatus.METHOD_NOT_ALLOWED, "PROPPATCH requires an object or collection key");
        }
        String lockHeader = extractLockHeader(request);
        String effectiveKey = target.trailingSlash() && !target.key().endsWith("/")
                ? target.key() + "/"
                : target.key();
        ObjectKey objectKey = ObjectKey.of(target.bucket(), effectiveKey);

        return guard(identity, "s3:PutObject", target.bucket(), effectiveKey, () ->
                checkS3ObjectLockAllowance(objectKey, lockHeader)
                        .flatMap(allowed -> {
                            if (!allowed) {
                                return textError(HttpStatus.LOCKED, "Resource is locked");
                            }
                            return request.bodyToMono(String.class)
                                    .defaultIfEmpty("")
                                    .flatMap(xmlBody -> {
                                        final PropPatchChanges changes;
                                        try {
                                            changes = parsePropPatchXml(xmlBody);
                                        } catch (IllegalArgumentException badXml) {
                                            return textError(HttpStatus.BAD_REQUEST, badXml.getMessage());
                                        }
                                        return objectService.getObject(objectKey)
                                                .flatMap(existing -> {
                                                    Map<String, String> updated = new LinkedHashMap<>(existing.userMetadata());
                                                    changes.toSet().forEach((propName, val) ->
                                                            updated.put(DAV_PROP_META_PREFIX + propName, val));
                                                    changes.toRemove().forEach(propName ->
                                                            updated.remove(DAV_PROP_META_PREFIX + propName));
                                                    return replaceObjectUserMetadata(existing, updated)
                                                            .flatMap(saved -> multiStatus(buildPropPatchResponseXml(
                                                                    pathMapper.hrefFor(target.bucket(), effectiveKey, target.trailingSlash()),
                                                                    changes)));
                                                })
                                                .switchIfEmpty(ServerResponse.notFound().build());
                                    });
                        }));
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
                                                        Map.of("x-amz-meta-webdav-collection", "true"),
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
            return textError(HttpStatus.METHOD_NOT_ALLOWED,
                    "GET is supported only on object resources; use PROPFIND on collections");
        }
        ObjectKey objectKey = ObjectKey.of(target.bucket(), target.key());
        String rangeHeader = request.headers().firstHeader(HttpHeaders.RANGE);
        if (rangeHeader != null && !rangeHeader.isBlank()) {
            return guard(identity, "s3:GetObject", target.bucket(), target.key(), () ->
                    objectService.getIntegrityVerifiedObjectWithContent(objectKey)
                            .flatMap(owc -> {
                                S3Object obj = owc.object();
                                long totalSize = obj.size();
                                ByteRange parsed = parseByteRange(rangeHeader.trim(), totalSize);
                                if (parsed == null) {
                                    owc.content().subscribe(DataBufferUtils::release);
                                    return ServerResponse.status(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE)
                                            .header(HttpHeaders.CONTENT_RANGE, "bytes */" + totalSize)
                                            .build();
                                }
                                long sliceLen = parsed.endInclusive() - parsed.start() + 1;
                                Flux<DataBuffer> sliced = sliceDataBufferRange(owc.content(), parsed.start(), sliceLen);
                                ServerResponse.BodyBuilder builder = ServerResponse.status(HttpStatus.PARTIAL_CONTENT)
                                        .header(HttpHeaders.ACCEPT_RANGES, "bytes")
                                        .header(HttpHeaders.CONTENT_RANGE,
                                                "bytes " + parsed.start() + "-" + parsed.endInclusive() + "/" + totalSize)
                                        .contentLength(sliceLen);
                                applyObjectHeaders(builder, obj);
                                return builder.body(sliced, DataBuffer.class);
                            })
                            .switchIfEmpty(ServerResponse.notFound().build()));
        }
        return guard(identity, "s3:GetObject", target.bucket(), target.key(), () ->
                objectService.getIntegrityVerifiedObjectWithContent(objectKey)
                        .flatMap(owc -> {
                            S3Object obj = owc.object();
                            ServerResponse.BodyBuilder builder = ServerResponse.ok()
                                    .header(HttpHeaders.ACCEPT_RANGES, "bytes")
                                    .contentLength(obj.size());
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
        String lockHeader = extractLockHeader(request);
        ConditionalWritePrecondition precondition;
        try {
            precondition = new ConditionalWritePrecondition(
                    request.headers().firstHeader(HttpHeaders.IF_MATCH),
                    request.headers().firstHeader(HttpHeaders.IF_NONE_MATCH));
        } catch (IllegalArgumentException badCond) {
            return textError(HttpStatus.BAD_REQUEST, badCond.getMessage());
        }

        ObjectKey objectKey = ObjectKey.of(target.bucket(), target.key());
        return guard(identity, "s3:PutObject", target.bucket(), target.key(), () ->
                checkObjectAndParentCollectionLock(objectKey, lockHeader)
                        .flatMap(allowed -> {
                            if (!allowed) {
                                return textError(HttpStatus.LOCKED,
                                        "Resource is locked; supply a matching Lock-Token in the If header");
                            }
                            return bucketService.findByName(target.bucket())
                                    .switchIfEmpty(Mono.error(new BucketNotFoundException(target.bucket())))
                                    .flatMap(bucket -> objectService.findByBucketAndKey(objectKey)
                                            .map(existing -> true)
                                            .defaultIfEmpty(false)
                                            .flatMap(existedBefore -> {
                                                long declaredLength = request.headers().contentLength().orElse(-1L);
                                                String contentType = request.headers().contentType()
                                                        .map(MediaType::toString)
                                                        .orElse(MediaType.APPLICATION_OCTET_STREAM_VALUE);
                                                Map<String, String> incomingMeta = extractUserMetadata(request.headers().asHttpHeaders());
                                                Flux<DataBuffer> body = request.body(BodyExtractors.toDataBuffers());
                                                return mergeActiveLockLeaseMetadata(objectKey, incomingMeta, lockHeader)
                                                        .flatMap(mergedMeta -> objectService.saveStreamWithAutoMultipart(
                                                                objectKey,
                                                                StorageClass.STANDARD.name(),
                                                                ObjectChecksum.of(Set.of()),
                                                                null,
                                                                contentType,
                                                                declaredLength,
                                                                mergedMeta,
                                                                body,
                                                                precondition))
                                                        .flatMap(result -> {
                                                            HttpStatus status = existedBefore
                                                                    ? HttpStatus.NO_CONTENT
                                                                    : HttpStatus.CREATED;
                                                            ServerResponse.BodyBuilder builder = ServerResponse.status(status);
                                                            S3Object saved = result.object();
                                                            if (saved != null && saved.etag() != null && !saved.etag().isBlank()) {
                                                                builder.header(HttpHeaders.ETAG, formatEtag(saved.etag()));
                                                            }
                                                            return builder.build();
                                                        });
                                            }))
                                    .onErrorResume(BucketNotFoundException.class,
                                            ex -> textError(HttpStatus.CONFLICT, "Target bucket does not exist"));
                        }));
    }

    private Mono<ServerResponse> handleCopy(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget source,
            AuthenticatedIdentity identity) {
        if (source.kind() != WebDavPathMapper.Kind.OBJECT || source.trailingSlash()) {
            return textError(HttpStatus.NOT_IMPLEMENTED, "COPY requires an object source path");
        }
        final WebDavPathMapper.WebDavTarget destination;
        try {
            destination = pathMapper.resolveDestinationHeader(request.headers().firstHeader("Destination"));
        } catch (IllegalArgumentException ex) {
            return textError(HttpStatus.BAD_REQUEST, ex.getMessage());
        }
        if (destination.kind() != WebDavPathMapper.Kind.OBJECT || destination.trailingSlash()) {
            return textError(HttpStatus.CONFLICT, "COPY destination must be an object path");
        }
        if (source.bucket().equals(destination.bucket()) && source.key().equals(destination.key())) {
            return textError(HttpStatus.FORBIDDEN, "Source and destination are identical");
        }
        boolean overwrite = !"F".equalsIgnoreCase(
                Objects.requireNonNullElse(request.headers().firstHeader("Overwrite"), "T").trim());
        String lockHeader = extractLockHeader(request);
        ObjectKey srcKey = ObjectKey.of(source.bucket(), source.key());
        ObjectKey dstKey = ObjectKey.of(destination.bucket(), destination.key());

        return guard(identity, "s3:GetObject", source.bucket(), source.key(), () ->
                guard(identity, "s3:PutObject", destination.bucket(), destination.key(), () ->
                        checkObjectAndParentCollectionLock(dstKey, lockHeader)
                                .flatMap(allowed -> {
                                    if (!allowed) {
                                        return textError(HttpStatus.LOCKED, "Destination resource is locked");
                                    }
                                    return objectService.findByBucketAndKey(dstKey)
                                            .map(existing -> true)
                                            .defaultIfEmpty(false)
                                            .flatMap(destExisted -> {
                                                if (destExisted && !overwrite) {
                                                    return textError(HttpStatus.PRECONDITION_FAILED,
                                                            "Destination exists and Overwrite is F");
                                                }
                                                return copyS3Object(srcKey, dstKey)
                                                        .flatMap(copied -> ServerResponse.status(
                                                                destExisted ? HttpStatus.NO_CONTENT : HttpStatus.CREATED).build())
                                                        .switchIfEmpty(ServerResponse.notFound().build());
                                            });
                                })));
    }

    private Mono<ServerResponse> handleMove(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget source,
            AuthenticatedIdentity identity) {
        if (source.kind() != WebDavPathMapper.Kind.OBJECT) {
            return textError(HttpStatus.NOT_IMPLEMENTED, "Bucket root MOVE is not supported");
        }
        final WebDavPathMapper.WebDavTarget destination;
        try {
            destination = pathMapper.resolveDestinationHeader(request.headers().firstHeader("Destination"));
        } catch (IllegalArgumentException ex) {
            return textError(HttpStatus.BAD_REQUEST, ex.getMessage());
        }
        if (destination.kind() != WebDavPathMapper.Kind.OBJECT) {
            return textError(HttpStatus.CONFLICT, "MOVE destination must be within a bucket");
        }
        if (!source.bucket().equals(destination.bucket())) {
            return textError(HttpStatus.CONFLICT, "Cross-bucket MOVE is not supported as an atomic rename");
        }
        String srcClean = stripTrailingSlash(source.key());
        String dstClean = stripTrailingSlash(destination.key());
        if (srcClean.equals(dstClean)) {
            return textError(HttpStatus.FORBIDDEN, "Source and destination are identical");
        }
        boolean overwrite = !"F".equalsIgnoreCase(
                Objects.requireNonNullElse(request.headers().firstHeader("Overwrite"), "T").trim());
        String lockHeader = extractLockHeader(request);

        return guard(identity, "s3:GetObject", source.bucket(), source.key(), () ->
                guard(identity, "s3:DeleteObject", source.bucket(), source.key(), () ->
                        guard(identity, "s3:PutObject", destination.bucket(), destination.key(), () -> {
                            ObjectKey srcKey = ObjectKey.of(source.bucket(), source.key());
                            ObjectKey dstKey = ObjectKey.of(destination.bucket(), destination.key());
                            if (!source.trailingSlash()) {
                                return objectService.findByBucketAndKey(srcKey)
                                        .flatMap(srcObj -> checkObjectAndParentCollectionLock(srcKey, lockHeader)
                                                .zipWith(checkObjectAndParentCollectionLock(dstKey, lockHeader))
                                                .flatMap(locks -> {
                                                    if (!locks.getT1() || !locks.getT2()) {
                                                        return textError(HttpStatus.LOCKED,
                                                                "Source or destination resource is locked");
                                                    }
                                                    return moveSingleS3Object(srcKey, dstKey, overwrite)
                                                            .flatMap(overwritten -> ServerResponse.status(
                                                                    overwritten
                                                                            ? HttpStatus.NO_CONTENT
                                                                            : HttpStatus.CREATED).build());
                                                }))
                                        .switchIfEmpty(Mono.defer(() -> moveCollectionPrefix(
                                                source.bucket(), srcClean + "/", dstClean + "/", overwrite, lockHeader)));
                            }
                            return moveCollectionPrefix(
                                    source.bucket(), srcClean + "/", dstClean + "/", overwrite, lockHeader);
                        })));
    }

    private Mono<ServerResponse> moveCollectionPrefix(
            String bucket,
            String srcPrefix,
            String dstPrefix,
            boolean overwrite,
            String lockHeader) {
        if (dstPrefix.startsWith(srcPrefix)) {
            return textError(HttpStatus.CONFLICT, "Cannot MOVE a collection into its own descendant");
        }
        return objectService.findByBucketAndKey(ObjectKey.of(bucket, dstPrefix))
                .map(existing -> true)
                .defaultIfEmpty(false)
                .flatMap(dstExisted -> movePrefixPaged(
                                bucket,
                                srcPrefix,
                                dstPrefix,
                                overwrite,
                                properties.getMaxCollectionMutationObjects(),
                                lockHeader)
                        .flatMap(summary -> {
                            if (summary.limitExceeded()) {
                                return textError(HttpStatus.INSUFFICIENT_STORAGE,
                                        "Collection MOVE exceeds max-collection-mutation-objects limit");
                            }
                            if (summary.affectedObjects() == 0) {
                                return ServerResponse.notFound().build();
                            }
                            return ServerResponse.status(dstExisted ? HttpStatus.NO_CONTENT : HttpStatus.CREATED)
                                    .build();
                        }))
                .onErrorResume(IllegalStateException.class, ex ->
                        ex.getMessage() != null && ex.getMessage().startsWith("LOCKED:")
                                ? textError(HttpStatus.LOCKED, ex.getMessage())
                                : Mono.error(ex));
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
        String lockHeader = extractLockHeader(request);
        ObjectKey exactKey = ObjectKey.of(target.bucket(), target.key());
        return guard(identity, "s3:DeleteObject", target.bucket(), target.key(), () -> {
            if (!target.trailingSlash()) {
                return objectService.findByBucketAndKey(exactKey)
                        .flatMap(existing -> checkObjectAndParentCollectionLock(exactKey, lockHeader)
                                .flatMap(allowed -> {
                                    if (!allowed) {
                                        return textError(HttpStatus.LOCKED, "Resource is locked");
                                    }
                                    return objectService.deleteObject(existing)
                                            .then(ServerResponse.noContent().build());
                                }))
                        .switchIfEmpty(Mono.defer(() -> deleteCollectionPrefix(
                                target.bucket(), stripTrailingSlash(target.key()) + "/", lockHeader)));
            }
            return deleteCollectionPrefix(
                    target.bucket(), stripTrailingSlash(target.key()) + "/", lockHeader);
        });
    }

    private Mono<ServerResponse> deleteCollectionPrefix(
            String bucket, String dirPrefix, String lockHeader) {
        return deletePrefixPaged(
                        bucket,
                        dirPrefix,
                        properties.getMaxCollectionMutationObjects(),
                        lockHeader)
                .flatMap(summary -> {
                    if (summary.limitExceeded()) {
                        return textError(HttpStatus.INSUFFICIENT_STORAGE,
                                "Collection DELETE exceeds max-collection-mutation-objects limit");
                    }
                    if (summary.affectedObjects() == 0) {
                        return ServerResponse.notFound().build();
                    }
                    return ServerResponse.noContent().build();
                })
                .onErrorResume(IllegalStateException.class, ex ->
                        ex.getMessage() != null && ex.getMessage().startsWith("LOCKED:")
                                ? textError(HttpStatus.LOCKED, ex.getMessage())
                                : Mono.error(ex));
    }

    private Mono<ServerResponse> handleLock(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget target,
            AuthenticatedIdentity identity) {
        if (target.kind() != WebDavPathMapper.Kind.OBJECT) {
            return textError(HttpStatus.NOT_IMPLEMENTED, "LOCK requires an object or collection path within a bucket");
        }
        String effectiveKey = target.trailingSlash() && !target.key().endsWith("/")
                ? target.key() + "/"
                : target.key();
        ObjectKey lockKey = ObjectKey.of(target.bucket(), effectiveKey);
        return guard(identity, "s3:PutObject", target.bucket(), effectiveKey, () -> {
            Duration requestedTtl = parseTimeoutHeader(request.headers().firstHeader("Timeout"));
            Duration clampedTtl = clampLockTtl(requestedTtl);
            String depth = target.trailingSlash() ? "infinity" : "0";
            return acquireS3ObjectLockLease(
                            lockKey,
                            identity.principalId().value(),
                            clampedTtl)
                    .flatMap(outcome -> switch (outcome.status()) {
                        case CONFLICT -> textError(HttpStatus.LOCKED, "Resource is already locked");
                        case ACQUIRED -> {
                            S3LockLease lease = outcome.lease();
                            long seconds = Math.max(1L,
                                    Duration.between(lease.acquiredAt(), lease.expiresAt()).getSeconds());
                            String xml = "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n"
                                    + "<D:prop xmlns:D=\"DAV:\">\n"
                                    + "  <D:lockdiscovery>\n"
                                    + "    <D:activelock>\n"
                                    + "      <D:locktype><D:write/></D:locktype>\n"
                                    + "      <D:lockscope><D:exclusive/></D:lockscope>\n"
                                    + "      <D:depth>" + depth + "</D:depth>\n"
                                    + "      <D:owner>" + escapeXml(lease.owner()) + "</D:owner>\n"
                                    + "      <D:timeout>Second-" + seconds + "</D:timeout>\n"
                                    + "      <D:locktoken><D:href>" + escapeXml(lease.token()) + "</D:href></D:locktoken>\n"
                                    + "    </D:activelock>\n"
                                    + "  </D:lockdiscovery>\n"
                                    + "</D:prop>\n";
                            HttpStatus status = lease.createdEmptyResource()
                                    ? HttpStatus.CREATED
                                    : HttpStatus.OK;
                            yield ServerResponse.status(status)
                                    .contentType(XML_UTF8)
                                    .header("Lock-Token", "<" + lease.token() + ">")
                                    .bodyValue(xml);
                        }
                    });
        });
    }

    private Mono<ServerResponse> handleUnlock(
            ServerRequest request,
            WebDavPathMapper.WebDavTarget target,
            AuthenticatedIdentity identity) {
        if (target.kind() != WebDavPathMapper.Kind.OBJECT) {
            return textError(HttpStatus.NOT_IMPLEMENTED, "UNLOCK requires an object or collection path within a bucket");
        }
        String effectiveKey = target.trailingSlash() && !target.key().endsWith("/")
                ? target.key() + "/"
                : target.key();
        return guard(identity, "s3:PutObject", target.bucket(), effectiveKey, () -> {
            String tokenHeader = request.headers().firstHeader("Lock-Token");
            return releaseS3ObjectLockLease(
                            ObjectKey.of(target.bucket(), effectiveKey),
                            tokenHeader)
                    .flatMap(status -> switch (status) {
                        case RELEASED -> ServerResponse.noContent().build();
                        case NOT_LOCKED, TOKEN_MISMATCH ->
                                textError(HttpStatus.CONFLICT, "Lock token does not match an active lock");
                    });
        });
    }

    /**
     * Verifies both the exact key's S3 lock lease and any enclosing parent directory marker's
     * S3 collection lock lease ({@code Depth: infinity} over {@code dir/} markers).
     */
    private Mono<Boolean> checkObjectAndParentCollectionLock(ObjectKey objectKey, String lockHeader) {
        List<ObjectKey> candidates = new ArrayList<>();
        candidates.add(objectKey);
        String key = objectKey.key();
        int idx = 0;
        while ((idx = key.indexOf('/', idx)) >= 0) {
            String dirMarker = key.substring(0, idx + 1);
            if (!dirMarker.equals(key)) {
                candidates.add(ObjectKey.of(objectKey.bucket(), dirMarker));
            }
            idx++;
        }
        return Flux.fromIterable(candidates)
                .concatMap(candidate -> checkS3ObjectLockAllowance(candidate, lockHeader))
                .all(Boolean::booleanValue);
    }

    // ── Pure S3 Application Counterpart Compositions ──

    private enum LockAcquireStatus { ACQUIRED, CONFLICT }
    private enum LockReleaseStatus { RELEASED, NOT_LOCKED, TOKEN_MISMATCH }
    private record S3LockLease(
            String token, String owner, Instant acquiredAt, Instant expiresAt, boolean createdEmptyResource) {}
    private record LockAcquireOutcome(LockAcquireStatus status, S3LockLease lease) {}
    private record PrefixMutationSummary(int affectedObjects, boolean limitExceeded) {}

    private Mono<S3Object> replaceObjectUserMetadata(S3Object existing, Map<String, String> updatedMetadata) {
        var checksum = existing.checksum() != null ? existing.checksum() : ObjectChecksum.of(Set.of());
        var replaced = ActiveS3Object.restoreActive(
                        existing.key(),
                        existing.storageClass(),
                        updatedMetadata,
                        existing.encryption(),
                        checksum,
                        existing.size(),
                        existing.createdAt(),
                        List.of())
                .withEtag(existing.etag())
                .withObjectTags(existing.objectTags())
                .clearEvents();
        return objectService.saveObject(replaced).map(r -> r.aggregate());
    }

    private Mono<S3Object> copyS3Object(ObjectKey srcKey, ObjectKey dstKey) {
        return objectService.getIntegrityVerifiedObjectWithContent(srcKey)
                .flatMap(owc -> {
                    S3Object srcObj = owc.object();
                    Map<String, String> cleanMeta = new LinkedHashMap<>();
                    srcObj.userMetadata().forEach((k, v) -> {
                        if (!k.toLowerCase(Locale.ROOT).startsWith("x-amz-meta-magrathea-lock-")) {
                            cleanMeta.put(k, v);
                        }
                    });
                    return objectService.saveVersionedObjectWithContent(
                                    dstKey,
                                    srcObj.storageClass(),
                                    ObjectChecksum.of(Set.of()),
                                    srcObj.encryption(),
                                    MediaType.APPLICATION_OCTET_STREAM_VALUE,
                                    srcObj.size(),
                                    cleanMeta,
                                    owc.content(),
                                    ConditionalWritePrecondition.unconditional())
                            .map(ReactiveObjectService.VersionedObjectResult::object);
                });
    }

    private Mono<Boolean> moveSingleS3Object(ObjectKey srcKey, ObjectKey dstKey, boolean overwrite) {
        return objectService.findByBucketAndKey(dstKey)
                .map(existing -> true)
                .defaultIfEmpty(false)
                .flatMap(destExists -> {
                    if (destExists && !overwrite) {
                        return Mono.error(new ObjectWritePreconditionFailedException());
                    }
                    if (srcKey.bucket().equals(dstKey.bucket())) {
                        return objectService.renameObject(srcKey.bucket(), srcKey, dstKey)
                                .thenReturn(destExists);
                    }
                    return copyS3Object(srcKey, dstKey)
                            .then(objectService.deleteObject(srcKey))
                            .thenReturn(destExists);
                });
    }

    private Mono<PrefixMutationSummary> movePrefixPaged(
            String bucket,
            String srcPrefix,
            String dstPrefix,
            boolean overwrite,
            int maxObjects,
            String lockHeader) {
        return collectPrefixObjectsBounded(bucket, srcPrefix, maxObjects)
                .flatMap(collected -> {
                    if (collected.limitExceeded()) {
                        return Mono.just(new PrefixMutationSummary(0, true));
                    }
                    if (collected.objects().isEmpty()) {
                        return Mono.just(new PrefixMutationSummary(0, false));
                    }
                    return Flux.fromIterable(collected.objects())
                            .concatMap(obj -> {
                                ObjectKey src = obj.key();
                                String suffix = src.key().substring(srcPrefix.length());
                                ObjectKey dst = ObjectKey.of(bucket, dstPrefix + suffix);
                                return checkObjectAndParentCollectionLock(src, lockHeader)
                                        .zipWith(checkObjectAndParentCollectionLock(dst, lockHeader))
                                        .flatMap(locks -> {
                                            if (!locks.getT1() || !locks.getT2()) {
                                                return Mono.error(new IllegalStateException("LOCKED: " + src.key()));
                                            }
                                            if (!overwrite) {
                                                return objectService.findByBucketAndKey(dst)
                                                        .flatMap(existing -> Mono.<Void>error(
                                                                new ObjectWritePreconditionFailedException()))
                                                        .switchIfEmpty(Mono.empty());
                                            }
                                            return Mono.empty();
                                        });
                            })
                            .then(Flux.fromIterable(collected.objects())
                                    .concatMap(obj -> {
                                        ObjectKey src = obj.key();
                                        String suffix = src.key().substring(srcPrefix.length());
                                        ObjectKey dst = ObjectKey.of(bucket, dstPrefix + suffix);
                                        return moveSingleS3Object(src, dst, overwrite);
                                    })
                                    .count())
                            .map(cnt -> new PrefixMutationSummary(cnt.intValue(), false));
                });
    }

    private Mono<PrefixMutationSummary> deletePrefixPaged(
            String bucket, String prefix, int maxObjects, String lockHeader) {
        return collectPrefixObjectsBounded(bucket, prefix, maxObjects)
                .flatMap(collected -> {
                    if (collected.limitExceeded()) {
                        return Mono.just(new PrefixMutationSummary(0, true));
                    }
                    if (collected.objects().isEmpty()) {
                        return Mono.just(new PrefixMutationSummary(0, false));
                    }
                    return Flux.fromIterable(collected.objects())
                            .concatMap(obj -> checkObjectAndParentCollectionLock(obj.key(), lockHeader)
                                    .flatMap(ok -> ok
                                            ? Mono.empty()
                                            : Mono.error(new IllegalStateException("LOCKED: " + obj.key().key()))))
                            .then(Flux.fromIterable(collected.objects())
                                    .concatMap(obj -> objectService.deleteObject(obj))
                                    .then(Mono.just(new PrefixMutationSummary(collected.objects().size(), false))));
                });
    }

    private record BoundedPrefixBatch(List<S3Object> objects, boolean limitExceeded) {}

    private Mono<BoundedPrefixBatch> collectPrefixObjectsBounded(String bucket, String prefix, int maxObjects) {
        return Mono.defer(() -> {
            List<S3Object> acc = new ArrayList<>();
            int pageSize = Math.min(Math.max(maxObjects + 1, 64), 512);
            return fetchPrefixBatch(bucket, prefix, "", pageSize, maxObjects, acc)
                    .map(exceeded -> new BoundedPrefixBatch(acc, exceeded));
        });
    }

    private Mono<Boolean> fetchPrefixBatch(
            String bucket, String prefix, String afterKey, int pageSize, int maxObjects, List<S3Object> acc) {
        return objectService.findByBucketPage(
                        new S3ObjectListingPageQuery(bucket, prefix, afterKey, pageSize, List.of(".magrathea-internal/")))
                .collectList()
                .flatMap(page -> {
                    if (page.isEmpty()) {
                        return Mono.just(false);
                    }
                    String lastKey = afterKey;
                    for (S3Object obj : page) {
                        lastKey = obj.key().key();
                        if (lastKey.startsWith(prefix)) {
                            acc.add(obj);
                            if (acc.size() > maxObjects) {
                                return Mono.just(true);
                            }
                        }
                    }
                    if (page.size() < pageSize) {
                        return Mono.just(false);
                    }
                    return fetchPrefixBatch(bucket, prefix, lastKey, pageSize, maxObjects, acc);
                });
    }

    private Mono<LockAcquireOutcome> acquireS3ObjectLockLease(ObjectKey key, String owner, Duration ttl) {
        Instant now = Instant.now();
        Instant expiresAt = now.plus(ttl);
        String token = "opaquelocktoken:" + UUID.randomUUID();
        return objectService.verifyBucketExists(key.bucket())
                .then(objectService.findByBucketAndKey(key))
                .flatMap(existing -> isCurrentlyLocked(existing, key, now)
                        .flatMap(locked -> {
                            if (locked) {
                                return Mono.just(new LockAcquireOutcome(LockAcquireStatus.CONFLICT, null));
                            }
                            Map<String, String> updated = new LinkedHashMap<>(existing.userMetadata());
                            updated.put(LOCK_TOKEN_META, token);
                            updated.put(LOCK_OWNER_META, owner);
                            updated.put(LOCK_EXPIRES_META, Long.toString(expiresAt.getEpochSecond()));
                            return replaceObjectUserMetadata(existing, updated)
                                    .thenReturn(new LockAcquireOutcome(
                                            LockAcquireStatus.ACQUIRED,
                                            new S3LockLease(token, owner, now, expiresAt, false)));
                        }))
                .switchIfEmpty(Mono.defer(() -> {
                    Map<String, String> meta = new LinkedHashMap<>();
                    meta.put(LOCK_TOKEN_META, token);
                    meta.put(LOCK_OWNER_META, owner);
                    meta.put(LOCK_EXPIRES_META, Long.toString(expiresAt.getEpochSecond()));
                    if (key.key().endsWith("/")) {
                        meta.put("x-amz-meta-webdav-collection", "true");
                    }
                    return objectService.saveVersionedObjectWithContent(
                                    key,
                                    StorageClass.STANDARD.name(),
                                    ObjectChecksum.of(Set.of()),
                                    null,
                                    key.key().endsWith("/") ? "application/x-directory" : MediaType.APPLICATION_OCTET_STREAM_VALUE,
                                    0L,
                                    meta,
                                    Flux.empty(),
                                    new ConditionalWritePrecondition(null, "*"))
                            .thenReturn(new LockAcquireOutcome(
                                    LockAcquireStatus.ACQUIRED,
                                    new S3LockLease(token, owner, now, expiresAt, true)))
                            .onErrorResume(ObjectWritePreconditionFailedException.class,
                                    e -> Mono.just(new LockAcquireOutcome(LockAcquireStatus.CONFLICT, null)));
                }));
    }

    private Mono<LockReleaseStatus> releaseS3ObjectLockLease(ObjectKey key, String presentedTokenHeader) {
        if (presentedTokenHeader == null || presentedTokenHeader.isBlank()) {
            return Mono.just(LockReleaseStatus.TOKEN_MISMATCH);
        }
        Instant now = Instant.now();
        return objectService.findByBucketAndKey(key)
                .flatMap(existing -> {
                    String activeToken = activeLockToken(existing.userMetadata(), now);
                    if (activeToken == null) {
                        return Mono.just(LockReleaseStatus.NOT_LOCKED);
                    }
                    if (!presentedTokenHeader.contains(activeToken)) {
                        return Mono.just(LockReleaseStatus.TOKEN_MISMATCH);
                    }
                    Map<String, String> cleaned = new LinkedHashMap<>(existing.userMetadata());
                    cleaned.remove(LOCK_TOKEN_META);
                    cleaned.remove(LOCK_OWNER_META);
                    cleaned.remove(LOCK_EXPIRES_META);
                    return replaceObjectUserMetadata(existing, cleaned)
                            .thenReturn(LockReleaseStatus.RELEASED);
                })
                .defaultIfEmpty(LockReleaseStatus.NOT_LOCKED);
    }

    private Mono<Boolean> checkS3ObjectLockAllowance(ObjectKey key, String presentedTokenHeader) {
        Instant now = Instant.now();
        return objectService.findByBucketAndKey(key)
                .flatMap(existing -> isProtectedByRegulatoryWorm(key, now)
                        .flatMap(wormProtected -> {
                            if (wormProtected) {
                                return Mono.just(false);
                            }
                            String activeToken = activeLockToken(existing.userMetadata(), now);
                            if (activeToken != null) {
                                return Mono.just(presentedTokenHeader != null
                                        && presentedTokenHeader.contains(activeToken));
                            }
                            return Mono.just(true);
                        }))
                .defaultIfEmpty(true);
    }

    private Mono<Boolean> isProtectedByRegulatoryWorm(ObjectKey key, Instant now) {
        return objectService.getObjectLegalHold(key.bucket(), key)
                .filter(LegalHold::status)
                .map(ignored -> true)
                .switchIfEmpty(Mono.defer(() -> objectService.getObjectLockConfiguration(key.bucket(), key)
                        .map(cfg -> cfg.retention().appliedAt().plus(cfg.retention().duration()).isAfter(now))
                        .defaultIfEmpty(false)))
                .onErrorResume(Throwable.class, ignored -> Mono.just(false));
    }

    private Mono<Map<String, String>> mergeActiveLockLeaseMetadata(
            ObjectKey key, Map<String, String> incoming, String presentedTokenHeader) {
        Map<String, String> base = new LinkedHashMap<>(incoming == null ? Map.of() : incoming);
        Instant now = Instant.now();
        return objectService.findByBucketAndKey(key)
                .map(existing -> {
                    String activeToken = activeLockToken(existing.userMetadata(), now);
                    if (activeToken != null && presentedTokenHeader != null && presentedTokenHeader.contains(activeToken)) {
                        base.put(LOCK_TOKEN_META, activeToken);
                        String owner = existing.userMetadata().get(LOCK_OWNER_META);
                        String exp = existing.userMetadata().get(LOCK_EXPIRES_META);
                        if (owner != null) {
                            base.put(LOCK_OWNER_META, owner);
                        }
                        if (exp != null) {
                            base.put(LOCK_EXPIRES_META, exp);
                        }
                    }
                    return base;
                })
                .defaultIfEmpty(base);
    }

    private Mono<Boolean> isCurrentlyLocked(S3Object existing, ObjectKey key, Instant now) {
        if (activeLockToken(existing.userMetadata(), now) != null) {
            return Mono.just(true);
        }
        return isProtectedByRegulatoryWorm(key, now);
    }

    private static String activeLockToken(Map<String, String> userMetadata, Instant now) {
        if (userMetadata == null || userMetadata.isEmpty()) {
            return null;
        }
        String token = null;
        String expiresStr = null;
        for (Map.Entry<String, String> e : userMetadata.entrySet()) {
            String k = e.getKey().toLowerCase(Locale.ROOT);
            if (LOCK_TOKEN_META.equals(k)) {
                token = e.getValue();
            } else if (LOCK_EXPIRES_META.equals(k)) {
                expiresStr = e.getValue();
            }
        }
        if (token == null || token.isBlank()) {
            return null;
        }
        if (expiresStr != null && !expiresStr.isBlank()) {
            try {
                long expEpoch = Long.parseLong(expiresStr.trim());
                if (now.getEpochSecond() >= expEpoch) {
                    return null;
                }
            } catch (NumberFormatException ignored) {
                // Keep fail-closed if malformed timestamp
            }
        }
        return token;
    }

    private static Flux<DataBuffer> sliceDataBufferRange(Flux<DataBuffer> source, long offset, long length) {
        if (length <= 0) {
            return source.doOnNext(DataBufferUtils::release).thenMany(Flux.empty());
        }
        return Flux.defer(() -> {
            AtomicLong pos = new AtomicLong(0L);
            AtomicBoolean finished = new AtomicBoolean(false);
            long endExclusive = offset + length;
            return source
                    .takeUntil(buf -> pos.get() >= endExclusive)
                    .concatMap(buffer -> {
                        if (finished.get()) {
                            DataBufferUtils.release(buffer);
                            return Mono.empty();
                        }
                        int readable = buffer.readableByteCount();
                        long chunkStart = pos.getAndAdd(readable);
                        long chunkEnd = chunkStart + readable;
                        if (chunkEnd <= offset || chunkStart >= endExclusive) {
                            DataBufferUtils.release(buffer);
                            if (chunkStart >= endExclusive) {
                                finished.set(true);
                            }
                            return Mono.empty();
                        }
                        int sliceStart = (int) Math.max(0L, offset - chunkStart);
                        int sliceEnd = (int) Math.min((long) readable, endExclusive - chunkStart);
                        int sliceLen = sliceEnd - sliceStart;
                        if (chunkStart + sliceEnd >= endExclusive) {
                            finished.set(true);
                        }
                        if (sliceStart == 0 && sliceLen == readable) {
                            return Mono.just(buffer);
                        }
                        try {
                            byte[] bytes = new byte[sliceLen];
                            buffer.readPosition(buffer.readPosition() + sliceStart);
                            buffer.read(bytes);
                            DataBuffer out = buffer.factory().wrap(bytes);
                            return Mono.just(out);
                        } finally {
                            DataBufferUtils.release(buffer);
                        }
                    });
        });
    }

    private static final class WebDavAuthorizationDeniedException extends RuntimeException {
        WebDavAuthorizationDeniedException(String reason) {
            super("Object Store operation denied: " + reason);
        }
    }

    private Duration clampLockTtl(Duration requested) {
        Duration def = Duration.ofSeconds(properties.getDefaultLockTtlSeconds());
        Duration max = Duration.ofSeconds(properties.getMaxLockTtlSeconds());
        if (requested == null || requested.isNegative() || requested.isZero()) {
            return def;
        }
        return requested.compareTo(max) > 0 ? max : requested;
    }

    private Mono<ServerResponse> guard(
            AuthenticatedIdentity identity,
            String action,
            String bucket,
            String key,
            java.util.function.Supplier<Mono<ServerResponse>> supplier) {
        Map<String, String> resource = Map.of(
                "bucket", bucket == null ? "" : bucket,
                "key", key == null ? "" : key,
                "ingressChannel", INGRESS_CHANNEL);
        return authorizer.evaluate(identity, resource, action)
                .flatMap(decision -> decision.isAllowed()
                        ? supplier.get()
                        : Mono.error(new WebDavAuthorizationDeniedException(decision.reasonCode())));
    }

    private record PropfindChildren(Set<String> dirs, Map<String, S3Object> files, boolean hasAnyMatch) {}

    private Mono<PropfindChildren> scanDirectPropfindChildrenPaged(String bucket, String prefix, int maxChildren) {
        return Mono.defer(() -> {
            Set<String> childDirs = new TreeSet<>();
            Map<String, S3Object> childFiles = new TreeMap<>();
            List<String> excludedPrefixes = new ArrayList<>();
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
                        new S3ObjectListingPageQuery(bucket, prefix, afterKey, pageSize, excludedPrefixes))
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
        for (Map.Entry<String, String> entry : obj.userMetadata().entrySet()) {
            String k = entry.getKey().toLowerCase(Locale.ROOT);
            if (k.startsWith(DAV_PROP_META_PREFIX)) {
                String tagName = sanitizeXmlTagName(k.substring(DAV_PROP_META_PREFIX.length()));
                if (!tagName.isEmpty()) {
                    xml.append("        <M:").append(tagName)
                            .append(" xmlns:M=\"urn:magrathea:dav:props\">")
                            .append(escapeXml(entry.getValue()))
                            .append("</M:").append(tagName).append(">\n");
                }
            }
        }
        xml.append("      </D:prop>\n");
        xml.append("      <D:status>HTTP/1.1 200 OK</D:status>\n");
        xml.append("    </D:propstat>\n");
        xml.append("  </D:response>\n");
    }

    private record PropPatchChanges(Map<String, String> toSet, List<String> toRemove) {}

    private static PropPatchChanges parsePropPatchXml(String xmlBody) {
        if (xmlBody == null || xmlBody.isBlank()) {
            throw new IllegalArgumentException("PROPPATCH requires an XML propertyupdate body");
        }
        try {
            DocumentBuilderFactory dbf = DocumentBuilderFactory.newInstance();
            dbf.setNamespaceAware(true);
            dbf.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            Document doc = dbf.newDocumentBuilder()
                    .parse(new ByteArrayInputStream(xmlBody.getBytes(StandardCharsets.UTF_8)));
            Element root = doc.getDocumentElement();
            if (root == null || !"propertyupdate".equalsIgnoreCase(localNameOf(root))) {
                throw new IllegalArgumentException("Root element must be propertyupdate");
            }
            Map<String, String> toSet = new LinkedHashMap<>();
            List<String> toRemove = new ArrayList<>();
            NodeList actions = root.getChildNodes();
            for (int i = 0; i < actions.getLength(); i++) {
                Node action = actions.item(i);
                if (action.getNodeType() != Node.ELEMENT_NODE) {
                    continue;
                }
                String actionName = localNameOf(action).toLowerCase(Locale.ROOT);
                if (!"set".equals(actionName) && !"remove".equals(actionName)) {
                    continue;
                }
                NodeList propsContainers = action.getChildNodes();
                for (int j = 0; j < propsContainers.getLength(); j++) {
                    Node propContainer = propsContainers.item(j);
                    if (propContainer.getNodeType() != Node.ELEMENT_NODE
                            || !"prop".equalsIgnoreCase(localNameOf(propContainer))) {
                        continue;
                    }
                    NodeList props = propContainer.getChildNodes();
                    for (int p = 0; p < props.getLength(); p++) {
                        Node prop = props.item(p);
                        if (prop.getNodeType() != Node.ELEMENT_NODE) {
                            continue;
                        }
                        String propName = sanitizeXmlTagName(localNameOf(prop).toLowerCase(Locale.ROOT));
                        if (propName.isEmpty()) {
                            continue;
                        }
                        if ("set".equals(actionName)) {
                            toSet.put(propName, prop.getTextContent() == null ? "" : prop.getTextContent());
                        } else {
                            toRemove.add(propName);
                        }
                    }
                }
            }
            return new PropPatchChanges(toSet, toRemove);
        } catch (IllegalArgumentException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalArgumentException("Malformed PROPPATCH XML: " + ex.getMessage(), ex);
        }
    }

    private static String buildPropPatchResponseXml(String href, PropPatchChanges changes) {
        StringBuilder xml = new StringBuilder();
        xml.append("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n");
        xml.append("<D:multistatus xmlns:D=\"DAV:\" xmlns:M=\"urn:magrathea:dav:props\">\n");
        xml.append("  <D:response>\n");
        xml.append("    <D:href>").append(escapeXml(href)).append("</D:href>\n");
        xml.append("    <D:propstat>\n");
        xml.append("      <D:prop>\n");
        for (String name : changes.toSet().keySet()) {
            xml.append("        <M:").append(name).append("/>\n");
        }
        for (String name : changes.toRemove()) {
            xml.append("        <M:").append(name).append("/>\n");
        }
        xml.append("      </D:prop>\n");
        xml.append("      <D:status>HTTP/1.1 200 OK</D:status>\n");
        xml.append("    </D:propstat>\n");
        xml.append("  </D:response>\n");
        xml.append("</D:multistatus>\n");
        return xml.toString();
    }

    private static String localNameOf(Node node) {
        String local = node.getLocalName();
        if (local != null && !local.isBlank()) {
            return local;
        }
        String name = node.getNodeName();
        int colon = name.indexOf(':');
        return colon >= 0 ? name.substring(colon + 1) : name;
    }

    private static String sanitizeXmlTagName(String raw) {
        if (raw == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if ((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
                if (sb.isEmpty() && !(c >= 'a' && c <= 'z')) {
                    sb.append('p');
                }
                sb.append(c);
            }
        }
        return sb.toString();
    }

    private static void applyObjectHeaders(ServerResponse.BodyBuilder builder, S3Object obj) {
        if (obj.etag() != null && !obj.etag().isBlank()) {
            builder.header(HttpHeaders.ETAG, formatEtag(obj.etag()));
        }
        builder.header(HttpHeaders.LAST_MODIFIED, RFC_1123.format(obj.createdAt().toInstant()));
        for (Map.Entry<String, String> entry : obj.userMetadata().entrySet()) {
            String key = entry.getKey();
            String lower = key.toLowerCase(Locale.ROOT);
            if (lower.startsWith("x-amz-meta-magrathea-lock-")) {
                continue;
            }
            String headerName = lower.startsWith("x-amz-meta-") ? key : "x-amz-meta-" + key;
            builder.header(headerName, entry.getValue());
        }
    }

    private static Map<String, String> extractUserMetadata(HttpHeaders headers) {
        Map<String, String> metadata = new LinkedHashMap<>();
        headers.forEach((name, values) -> {
            String lower = name.toLowerCase(Locale.ROOT);
            if (lower.startsWith("x-amz-meta-")
                    && !lower.startsWith("x-amz-meta-magrathea-lock-")
                    && values != null && !values.isEmpty()) {
                metadata.put(lower, String.join(",", values));
            }
        });
        return metadata;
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

    private static String extractLockHeader(ServerRequest request) {
        return firstNonBlank(
                request.headers().firstHeader("If"),
                request.headers().firstHeader("Lock-Token"));
    }

    private static String stripTrailingSlash(String s) {
        if (s == null) {
            return "";
        }
        String res = s;
        while (res.endsWith("/") && res.length() > 1) {
            res = res.substring(0, res.length() - 1);
        }
        return res.equals("/") ? "" : res;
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
