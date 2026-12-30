package com.example.magrathea.s3tables;

import com.example.magrathea.tablestore.application.service.ReactiveIcebergCatalogService;
import com.example.magrathea.tablestore.application.service.ReactiveTableBucketService;
import com.example.magrathea.tablestore.domain.IcebergTable;
import com.example.magrathea.tablestore.domain.PartitionSpec;
import com.example.magrathea.tablestore.domain.TableBucket;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableAlreadyExistsException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableBucketAlreadyExistsException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableBucketNotEmptyException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableBucketNotFoundException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableCommitConflictException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableNamespaceAlreadyExistsException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableNamespaceNotEmptyException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableNamespaceNotFoundException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableNotFoundException;
import com.example.magrathea.tablestore.domain.TableMaintenancePolicy;
import com.example.magrathea.tablestore.domain.TableNamespace;
import com.example.magrathea.tablestore.domain.TableSchema;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Dual-surface reactive WebFlux handler implementing:
 * <ol>
 *   <li><b>Apache Iceberg REST Catalog v1 OpenAPI</b> ({@code /iceberg/v1/...})</li>
 *   <li><b>AWS S3 Tables REST API</b> ({@code /tables...})</li>
 * </ol>
 * Operates exclusively over {@link ReactiveTableBucketService} and
 * {@link ReactiveIcebergCatalogService} with zero dependency on {@code s3-reactive-api-adapter}.
 */
public final class S3TablesReactiveHandler {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final ReactiveTableBucketService tableBucketService;
    private final ReactiveIcebergCatalogService catalogService;
    private final S3TablesAuthenticationSupport authSupport;
    private final S3TablesProperties properties;
    private final java.util.concurrent.ConcurrentHashMap<String, String> resourcePolicies =
        new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.ConcurrentHashMap<String, TableMaintenancePolicy> perTableMaintenance =
        new java.util.concurrent.ConcurrentHashMap<>();

    public S3TablesReactiveHandler(
            ReactiveTableBucketService tableBucketService,
            ReactiveIcebergCatalogService catalogService,
            S3TablesAuthenticationSupport authSupport,
            S3TablesProperties properties) {
        this.tableBucketService = Objects.requireNonNull(tableBucketService, "tableBucketService");
        this.catalogService = Objects.requireNonNull(catalogService, "catalogService");
        this.authSupport = Objects.requireNonNull(authSupport, "authSupport");
        this.properties = Objects.requireNonNull(properties, "properties");
    }

    public Mono<ServerResponse> handle(ServerRequest request) {
        if (request.method() == HttpMethod.OPTIONS) {
            return withCors(ServerResponse.noContent()).build();
        }
        String rawPath = request.uri().getRawPath();
        String iceBase = stripTrailingSlash(properties.getIcebergBasePath());
        if (rawPath.equals(iceBase + "/oauth/tokens")) {
            return handleOAuthTokenExchange(request);
        }

        return authSupport.authenticate(request)
            .switchIfEmpty(Mono.defer(() -> Mono.error(new UnauthorizedException("Authentication required"))))
            .flatMap(session -> {
                if (rawPath.equals(iceBase) || rawPath.startsWith(iceBase + "/")) {
                    return dispatchIcebergRest(request, rawPath.substring(iceBase.length()), session);
                }
                String tblBase = stripTrailingSlash(properties.getTablesBasePath());
                if (rawPath.equals(tblBase) || rawPath.startsWith(tblBase + "/")) {
                    return dispatchS3Tables(request, rawPath.substring(tblBase.length()));
                }
                return icebergError(HttpStatus.NOT_FOUND, "NotFoundException", "Unknown S3 Tables route: " + rawPath);
            })
            .onErrorResume(this::mapError);
    }

    // ─────────────────────────────────────────────────────
    //  1. Apache Iceberg REST Catalog v1 (/iceberg/v1/...)
    // ─────────────────────────────────────────────────────

    private Mono<ServerResponse> handleOAuthTokenExchange(ServerRequest request) {
        if (request.method() != HttpMethod.POST) {
            return icebergError(HttpStatus.METHOD_NOT_ALLOWED, "NotAllowedException", "POST required");
        }
        return request.bodyToMono(String.class)
            .defaultIfEmpty("")
            .flatMap(formBody -> {
                Map<String, String> params = parseFormUrlEncoded(formBody);
                String clientId = params.getOrDefault("client_id", "");
                String clientSecret = params.getOrDefault("client_secret", "");
                if (clientId.isEmpty() && params.containsKey("credential")) {
                    String cred = params.get("credential");
                    int colon = cred.indexOf(':');
                    if (colon > 0) {
                        clientId = cred.substring(0, colon);
                        clientSecret = cred.substring(colon + 1);
                    }
                }
                return authSupport.issueOAuthToken(clientId, clientSecret)
                    .flatMap(issued -> jsonOk(Map.of(
                        "access_token", issued.token(),
                        "token_type", "bearer",
                        "issued_token_type", "urn:ietf:params:oauth:token-type:access_token",
                        "expires_in", 3600)))
                    .switchIfEmpty(icebergError(
                        HttpStatus.UNAUTHORIZED, "NotAuthorizedException", "Invalid client credentials"));
            });
    }

    private Mono<ServerResponse> dispatchIcebergRest(
            ServerRequest request,
            String subPath,
            S3TablesAuthenticationSupport.IssuedSession session) {
        List<String> segs = splitRawSegments(subPath);
        HttpMethod method = request.method();

        // GET /iceberg/v1/config?warehouse=...
        if (segs.size() == 1 && "config".equals(segs.get(0)) && method == HttpMethod.GET) {
            return handleIcebergConfig(request);
        }

        if (segs.size() < 2) {
            return icebergError(HttpStatus.NOT_FOUND, "NotFoundException", "Unknown Iceberg REST route");
        }

        String warehouseBucket = extractWarehouseBucketName(segs.get(0));

        // POST /iceberg/v1/{prefix}/transactions/commit
        if (segs.size() == 3 && "transactions".equals(segs.get(1)) && "commit".equals(segs.get(2))
                && method == HttpMethod.POST) {
            return readJson(request)
                .flatMap(body -> {
                    var changes = IcebergRestPayloadMapper.parseTransactionChanges(body);
                    return catalogService.commitTransaction(warehouseBucket, changes);
                })
                .then(withCors(ServerResponse.noContent()).build());
        }

        // POST /iceberg/v1/{prefix}/tables/rename
        if (segs.size() == 3 && "tables".equals(segs.get(1)) && "rename".equals(segs.get(2))
                && method == HttpMethod.POST) {
            return readJson(request)
                .flatMap(body -> {
                    List<String> srcNs = IcebergRestPayloadMapper.parseStringList(body.path("source").get("namespace"));
                    String srcName = body.path("source").path("name").asText();
                    List<String> dstNs = IcebergRestPayloadMapper.parseStringList(body.path("destination").get("namespace"));
                    String dstName = body.path("destination").path("name").asText();
                    return catalogService.renameTable(warehouseBucket, srcNs, srcName, dstNs, dstName);
                })
                .then(withCors(ServerResponse.noContent()).build());
        }

        if (!"namespaces".equals(segs.get(1))) {
            return icebergError(HttpStatus.NOT_FOUND, "NotFoundException", "Unknown Iceberg REST resource");
        }

        // /iceberg/v1/{prefix}/namespaces
        if (segs.size() == 2) {
            if (method == HttpMethod.GET) {
                List<String> parent = request.queryParam("parent")
                    .filter(s -> !s.isBlank())
                    .map(TableNamespace::parseRestNamespaceToken)
                    .orElse(List.of());
                return catalogService.listNamespaces(warehouseBucket, parent)
                    .map(TableNamespace::levels)
                    .collectList()
                    .flatMap(nsList -> jsonOk(Map.of("namespaces", nsList)));
            }
            if (method == HttpMethod.POST) {
                return readJson(request)
                    .flatMap(body -> {
                        List<String> levels = IcebergRestPayloadMapper.parseStringList(body.get("namespace"));
                        Map<String, String> props = IcebergRestPayloadMapper.parseStringMap(body.get("properties"));
                        return tableBucketService.getOrCreateTableBucket(warehouseBucket)
                            .then(catalogService.createNamespace(warehouseBucket, levels, props));
                    })
                    .flatMap(ns -> jsonOk(Map.of("namespace", ns.levels(), "properties", ns.properties())));
            }
        }

        // /iceberg/v1/{prefix}/namespaces/{namespace}
        if (segs.size() == 3) {
            List<String> nsLevels = TableNamespace.parseRestNamespaceToken(segs.get(2));
            if (method == HttpMethod.GET) {
                return catalogService.getNamespace(warehouseBucket, nsLevels)
                    .flatMap(ns -> jsonOk(Map.of("namespace", ns.levels(), "properties", ns.properties())));
            }
            if (method == HttpMethod.HEAD) {
                return catalogService.getNamespace(warehouseBucket, nsLevels)
                    .then(withCors(ServerResponse.noContent()).build());
            }
            if (method == HttpMethod.DELETE) {
                return catalogService.deleteNamespace(warehouseBucket, nsLevels)
                    .then(withCors(ServerResponse.noContent()).build());
            }
        }

        // POST /iceberg/v1/{prefix}/namespaces/{namespace}/properties
        if (segs.size() == 4 && "properties".equals(segs.get(3)) && method == HttpMethod.POST) {
            List<String> nsLevels = TableNamespace.parseRestNamespaceToken(segs.get(2));
            return readJson(request)
                .flatMap(body -> {
                    Map<String, String> updates = IcebergRestPayloadMapper.parseStringMap(body.get("updates"));
                    List<String> removals = IcebergRestPayloadMapper.parseStringList(body.get("removals"));
                    return catalogService.updateNamespaceProperties(warehouseBucket, nsLevels, updates, removals)
                        .flatMap(updated -> jsonOk(Map.of(
                            "updated", new ArrayList<>(updates.keySet()),
                            "removed", removals,
                            "missing", List.of())));
                });
        }

        // /iceberg/v1/{prefix}/namespaces/{namespace}/tables
        if (segs.size() == 4 && "tables".equals(segs.get(3))) {
            List<String> nsLevels = TableNamespace.parseRestNamespaceToken(segs.get(2));
            if (method == HttpMethod.GET) {
                return catalogService.listTables(warehouseBucket, nsLevels)
                    .map(t -> Map.of("namespace", t.namespace(), "name", t.name()))
                    .collectList()
                    .flatMap(identifiers -> jsonOk(Map.of("identifiers", identifiers)));
            }
            if (method == HttpMethod.POST) {
                return readJson(request)
                    .flatMap(body -> {
                        String name = body.path("name").asText();
                        TableSchema schema = IcebergRestPayloadMapper.parseSchema(body.get("schema"));
                        PartitionSpec spec = IcebergRestPayloadMapper.parsePartitionSpec(body.get("partition-spec"));
                        Map<String, String> props = IcebergRestPayloadMapper.parseStringMap(body.get("properties"));
                        boolean stageCreate = body.path("stage-create").asBoolean(false);
                        return catalogService.createTable(
                            warehouseBucket, nsLevels, name, schema, spec, props, stageCreate);
                    })
                    .flatMap(created -> jsonOk(IcebergRestPayloadMapper.toLoadTableResult(
                        created,
                        resolveS3Endpoint(request),
                        properties.getDefaultRegion(),
                        wantsVendedCredentials(request) ? session : null)));
            }
        }

        // /iceberg/v1/{prefix}/namespaces/{namespace}/tables/{table}
        if (segs.size() == 5 && "tables".equals(segs.get(3))) {
            List<String> nsLevels = TableNamespace.parseRestNamespaceToken(segs.get(2));
            String tableName = segs.get(4);
            if (method == HttpMethod.GET) {
                return catalogService.loadTable(warehouseBucket, nsLevels, tableName)
                    .flatMap(loaded -> jsonOk(IcebergRestPayloadMapper.toLoadTableResult(
                        loaded,
                        resolveS3Endpoint(request),
                        properties.getDefaultRegion(),
                        wantsVendedCredentials(request) ? session : null)));
            }
            if (method == HttpMethod.HEAD) {
                return catalogService.loadTable(warehouseBucket, nsLevels, tableName)
                    .then(withCors(ServerResponse.noContent()).build());
            }
            if (method == HttpMethod.POST) {
                return readJson(request)
                    .flatMap(body -> catalogService.commitTable(
                        warehouseBucket,
                        nsLevels,
                        tableName,
                        IcebergRestPayloadMapper.parseRequirements(body.get("requirements")),
                        IcebergRestPayloadMapper.parseUpdates(body.get("updates"))))
                    .flatMap(committed -> jsonOk(IcebergRestPayloadMapper.toCommitTableResponse(committed)));
            }
            if (method == HttpMethod.DELETE) {
                boolean purge = request.queryParam("purgeRequested")
                    .map(Boolean::parseBoolean).orElse(false);
                return catalogService.dropTable(warehouseBucket, nsLevels, tableName, purge)
                    .then(withCors(ServerResponse.noContent()).build());
            }
        }

        return icebergError(HttpStatus.NOT_FOUND, "NotFoundException", "Unsupported Iceberg REST endpoint");
    }

    private Mono<ServerResponse> handleIcebergConfig(ServerRequest request) {
        String rawWarehouse = request.queryParam("warehouse").orElse("default-lake");
        String prefix = extractWarehouseBucketName(rawWarehouse);
        String s3Endpoint = resolveS3Endpoint(request);
        Map<String, String> defaults = new LinkedHashMap<>();
        defaults.put("s3.endpoint", s3Endpoint);
        defaults.put("s3.path-style-access", "true");
        defaults.put("s3.region", properties.getDefaultRegion());
        defaults.put("client.region", properties.getDefaultRegion());

        Map<String, String> overrides = new LinkedHashMap<>();
        overrides.put("prefix", prefix);

        return tableBucketService.getOrCreateTableBucket(prefix)
            .then(jsonOk(Map.of(
                "defaults", defaults,
                "overrides", overrides,
                "endpoints", List.of(
                    "GET /v1/{prefix}/namespaces",
                    "POST /v1/{prefix}/namespaces",
                    "GET /v1/{prefix}/namespaces/{namespace}",
                    "DELETE /v1/{prefix}/namespaces/{namespace}",
                    "GET /v1/{prefix}/namespaces/{namespace}/tables",
                    "POST /v1/{prefix}/namespaces/{namespace}/tables",
                    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                    "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                    "POST /v1/{prefix}/transactions/commit",
                    "POST /v1/{prefix}/tables/rename"))));
    }

    // ─────────────────────────────────────────────────────
    //  2. AWS S3 Tables REST API (/tables...)
    // ─────────────────────────────────────────────────────

    private Mono<ServerResponse> dispatchS3Tables(ServerRequest request, String subPath) {
        List<String> segs = splitRawSegments(subPath);
        HttpMethod method = request.method();

        // PUT /tables (CreateTableBucket) & GET /tables (ListTableBuckets)
        if (segs.isEmpty()) {
            if (method == HttpMethod.PUT || method == HttpMethod.POST) {
                return readJson(request)
                    .flatMap(body -> tableBucketService.createTableBucket(body.path("name").asText()))
                    .flatMap(b -> jsonOk(toS3TablesBucketMap(b)));
            }
            if (method == HttpMethod.GET) {
                String prefix = request.queryParam("prefix").orElse("");
                return tableBucketService.listTableBuckets(prefix)
                    .map(this::toS3TablesBucketMap)
                    .collectList()
                    .flatMap(list -> jsonOk(Map.of("tableBuckets", list)));
            }
        }

        // /tables/{tableBucketARN}
        if (segs.size() == 1) {
            String bucketId = segs.get(0);
            if (method == HttpMethod.GET) {
                return tableBucketService.getTableBucket(bucketId)
                    .flatMap(b -> jsonOk(toS3TablesBucketMap(b)));
            }
            if (method == HttpMethod.DELETE) {
                return tableBucketService.deleteTableBucket(bucketId)
                    .then(withCors(ServerResponse.noContent()).build());
            }
        }

        // /tables/{tableBucketARN}/policy (PutTableBucketPolicy, GetTableBucketPolicy, DeleteTableBucketPolicy)
        if (segs.size() == 2 && "policy".equals(segs.get(1))) {
            String bucketId = segs.get(0);
            return tableBucketService.getTableBucket(bucketId)
                .flatMap(b -> {
                    String policyKey = "bucket:" + b.name();
                    if (method == HttpMethod.PUT) {
                        return readJson(request).flatMap(body -> {
                            String resourcePolicy = body.has("resourcePolicy")
                                ? (body.get("resourcePolicy").isTextual()
                                    ? body.get("resourcePolicy").asText()
                                    : body.get("resourcePolicy").toString())
                                : body.toString();
                            resourcePolicies.put(policyKey, resourcePolicy);
                            return jsonOk(Map.of("tableBucketARN", b.arn(), "resourcePolicy", resourcePolicy));
                        });
                    }
                    if (method == HttpMethod.GET) {
                        String existing = resourcePolicies.get(policyKey);
                        if (existing == null) {
                            return icebergError(HttpStatus.NOT_FOUND, "NotFoundException",
                                "No resource policy configured for table bucket: " + b.name());
                        }
                        return jsonOk(Map.of("tableBucketARN", b.arn(), "resourcePolicy", existing));
                    }
                    if (method == HttpMethod.DELETE) {
                        resourcePolicies.remove(policyKey);
                        return withCors(ServerResponse.noContent()).build();
                    }
                    return icebergError(HttpStatus.METHOD_NOT_ALLOWED, "NotAllowedException", "Unsupported method");
                });
        }

        // /tables/{tableBucketARN}/maintenance[/type]
        if ((segs.size() == 2 || segs.size() == 3) && "maintenance".equals(segs.get(1))) {
            String bucketId = segs.get(0);
            if (method == HttpMethod.GET) {
                return tableBucketService.getTableBucket(bucketId)
                    .flatMap(b -> jsonOk(Map.of(
                        "tableBucketARN", b.arn(),
                        "configuration", toMaintenanceMap(b.maintenancePolicy()))));
            }
            if (method == HttpMethod.PUT) {
                return tableBucketService.getTableBucket(bucketId)
                    .flatMap(current -> readJson(request).flatMap(body -> {
                        TableMaintenancePolicy cur = current.maintenancePolicy();
                        boolean snapEn = body.path("snapshotExpirationEnabled").asBoolean(cur.snapshotExpirationEnabled());
                        int maxAgeH = body.path("maxSnapshotAgeHours").asInt(cur.maxSnapshotAgeHours());
                        int minKeep = body.path("minSnapshotsToKeep").asInt(cur.minSnapshotsToKeep());
                        boolean orphanEn = body.path("orphanFileCleanupEnabled").asBoolean(cur.orphanFileCleanupEnabled());
                        int orphanAgeH = body.path("orphanMinAgeHours").asInt(cur.orphanMinAgeHours());
                        TableMaintenancePolicy next = new TableMaintenancePolicy(
                            snapEn, maxAgeH, minKeep, orphanEn, orphanAgeH);
                        return tableBucketService.updateMaintenancePolicy(bucketId, next);
                    }))
                    .flatMap(updated -> jsonOk(Map.of(
                        "tableBucketARN", updated.arn(),
                        "configuration", toMaintenanceMap(updated.maintenancePolicy()))));
            }
        }

        // /tables/{tableBucketARN}/namespaces
        if (segs.size() == 2 && "namespaces".equals(segs.get(1))) {
            String bucketId = segs.get(0);
            if (method == HttpMethod.PUT || method == HttpMethod.POST) {
                return readJson(request)
                    .flatMap(body -> {
                        List<String> levels = body.path("namespace").isArray()
                            ? IcebergRestPayloadMapper.parseStringList(body.get("namespace"))
                            : TableNamespace.parseRestNamespaceToken(body.path("namespace").asText());
                        Map<String, String> props = IcebergRestPayloadMapper.parseStringMap(body.get("properties"));
                        return catalogService.createNamespace(bucketId, levels, props);
                    })
                    .flatMap(ns -> jsonOk(Map.of(
                        "tableBucketARN", TableBucket.ARN_PREFIX + ns.tableBucketName(),
                        "namespace", ns.levels(),
                        "properties", ns.properties())));
            }
            if (method == HttpMethod.GET) {
                return catalogService.listNamespaces(bucketId, List.of())
                    .map(ns -> Map.of(
                        "namespace", ns.levels(),
                        "canonicalName", ns.canonicalName(),
                        "properties", ns.properties(),
                        "createdAt", ns.createdAt().toString()))
                    .collectList()
                    .flatMap(list -> jsonOk(Map.of("namespaces", list)));
            }
        }

        // /tables/{tableBucketARN}/namespaces/{namespace}
        if (segs.size() == 3 && "namespaces".equals(segs.get(1))) {
            String bucketId = segs.get(0);
            List<String> nsLevels = TableNamespace.parseRestNamespaceToken(segs.get(2));
            if (method == HttpMethod.GET) {
                return catalogService.getNamespace(bucketId, nsLevels)
                    .flatMap(ns -> jsonOk(Map.of(
                        "namespace", ns.levels(),
                        "properties", ns.properties(),
                        "createdAt", ns.createdAt().toString())));
            }
            if (method == HttpMethod.DELETE) {
                return catalogService.deleteNamespace(bucketId, nsLevels)
                    .then(withCors(ServerResponse.noContent()).build());
            }
        }

        // /tables/{tableBucketARN}/namespaces/{namespace}/tables
        if (segs.size() == 4 && "namespaces".equals(segs.get(1)) && "tables".equals(segs.get(3))) {
            String bucketId = segs.get(0);
            List<String> nsLevels = TableNamespace.parseRestNamespaceToken(segs.get(2));
            if (method == HttpMethod.PUT || method == HttpMethod.POST) {
                return readJson(request)
                    .flatMap(body -> {
                        String name = body.path("name").asText();
                        JsonNode metaNode = body.path("metadata").path("iceberg");
                        TableSchema schema = metaNode.has("schema")
                            ? IcebergRestPayloadMapper.parseSchema(metaNode.get("schema"))
                            : IcebergRestPayloadMapper.parseSchema(body.get("schema"));
                        PartitionSpec spec = metaNode.has("partitionSpec")
                            ? IcebergRestPayloadMapper.parsePartitionSpec(metaNode.get("partitionSpec"))
                            : IcebergRestPayloadMapper.parsePartitionSpec(body.get("partitionSpec"));
                        Map<String, String> props = IcebergRestPayloadMapper.parseStringMap(body.get("properties"));
                        return catalogService.createTable(bucketId, nsLevels, name, schema, spec, props, false);
                    })
                    .flatMap(t -> jsonOk(toS3TablesTableMap(t, request)));
            }
            if (method == HttpMethod.GET) {
                return catalogService.listTables(bucketId, nsLevels)
                    .map(t -> toS3TablesTableMap(t, request))
                    .collectList()
                    .flatMap(list -> jsonOk(Map.of("tables", list)));
            }
        }

        // /tables/{tableBucketARN}/namespaces/{namespace}/tables/{name}
        if (segs.size() == 5 && "namespaces".equals(segs.get(1)) && "tables".equals(segs.get(3))) {
            String bucketId = segs.get(0);
            List<String> nsLevels = TableNamespace.parseRestNamespaceToken(segs.get(2));
            String tableName = segs.get(4);
            if (method == HttpMethod.GET) {
                return catalogService.loadTable(bucketId, nsLevels, tableName)
                    .flatMap(t -> jsonOk(toS3TablesTableMap(t, request)));
            }
            if (method == HttpMethod.DELETE) {
                boolean purge = request.queryParam("purge").map(Boolean::parseBoolean).orElse(true);
                return catalogService.dropTable(bucketId, nsLevels, tableName, purge)
                    .then(withCors(ServerResponse.noContent()).build());
            }
        }

        // /tables/{tableBucketARN}/namespaces/{namespace}/tables/{name}/metadata-location
        if (segs.size() == 6 && "namespaces".equals(segs.get(1)) && "tables".equals(segs.get(3))
                && "metadata-location".equals(segs.get(5))) {
            String bucketId = segs.get(0);
            List<String> nsLevels = TableNamespace.parseRestNamespaceToken(segs.get(2));
            String tableName = segs.get(4);
            if (method == HttpMethod.GET) {
                return catalogService.loadTable(bucketId, nsLevels, tableName)
                    .flatMap(t -> jsonOk(Map.of(
                        "versionToken", t.versionToken(),
                        "metadataLocation", t.metadataLocation(),
                        "warehouseLocation", t.location())));
            }
            if (method == HttpMethod.PUT) {
                return readJson(request)
                    .flatMap(body -> catalogService.updateTableMetadataLocation(
                        bucketId,
                        nsLevels,
                        tableName,
                        body.path("versionToken").asText(),
                        body.path("metadataLocation").asText()))
                    .flatMap(updated -> jsonOk(Map.of(
                        "versionToken", updated.versionToken(),
                        "metadataLocation", updated.metadataLocation())));
            }
        }

        // /tables/{tableBucketARN}/namespaces/{namespace}/tables/{name}/preview
        if (segs.size() == 6 && "namespaces".equals(segs.get(1)) && "tables".equals(segs.get(3))
                && "preview".equals(segs.get(5)) && method == HttpMethod.GET) {
            String bucketId = segs.get(0);
            List<String> nsLevels = TableNamespace.parseRestNamespaceToken(segs.get(2));
            String tableName = segs.get(4);
            Long snapId = request.queryParam("snapshotId").filter(s -> !s.isBlank()).map(Long::parseLong).orElse(null);
            Long asOfMs = request.queryParam("asOfTimestampMs").filter(s -> !s.isBlank()).map(Long::parseLong).orElse(null);
            List<String> cols = request.queryParam("columns")
                .filter(s -> !s.isBlank())
                .map(s -> Arrays.stream(s.split(",")).map(String::trim).filter(c -> !c.isEmpty()).toList())
                .orElse(List.of());
            int limit = request.queryParam("limit").map(Integer::parseInt).orElse(50);
            return catalogService.previewTable(bucketId, nsLevels, tableName, snapId, asOfMs, cols, limit)
                .flatMap(res -> {
                    Map<String, Object> out = new LinkedHashMap<>();
                    out.put("resolvedSnapshotId", res.resolvedSnapshotId());
                    out.put("snapshotTimestampMillis", res.snapshotTimestampMillis());
                    out.put("columns", res.columns());
                    out.put("rows", res.rows());
                    out.put("dataFilesScanned", res.dataFilesScanned());
                    out.put("rangeBytesRead", res.rangeBytesRead());
                    return jsonOk(out);
                });
        }

        // /tables/{tableBucketARN}/namespaces/{namespace}/tables/{name}/rename (RenameTable)
        if (segs.size() == 6 && "namespaces".equals(segs.get(1)) && "tables".equals(segs.get(3))
                && "rename".equals(segs.get(5)) && (method == HttpMethod.PUT || method == HttpMethod.POST)) {
            String bucketId = segs.get(0);
            List<String> srcNs = TableNamespace.parseRestNamespaceToken(segs.get(2));
            String srcName = segs.get(4);
            return readJson(request)
                .flatMap(body -> {
                    List<String> dstNs = body.has("newNamespaceName")
                        ? (body.get("newNamespaceName").isArray()
                            ? IcebergRestPayloadMapper.parseStringList(body.get("newNamespaceName"))
                            : TableNamespace.parseRestNamespaceToken(body.path("newNamespaceName").asText()))
                        : srcNs;
                    String dstName = body.path("newName").asText(srcName);
                    return catalogService.renameTable(bucketId, srcNs, srcName, dstNs, dstName)
                        .then(catalogService.loadTable(bucketId, dstNs, dstName))
                        .flatMap(renamed -> jsonOk(toS3TablesTableMap(renamed, request)));
                });
        }

        // /tables/{tableBucketARN}/namespaces/{namespace}/tables/{name}/policy (PutTablePolicy, GetTablePolicy, DeleteTablePolicy)
        if (segs.size() == 6 && "namespaces".equals(segs.get(1)) && "tables".equals(segs.get(3))
                && "policy".equals(segs.get(5))) {
            String bucketId = segs.get(0);
            List<String> nsLevels = TableNamespace.parseRestNamespaceToken(segs.get(2));
            String tableName = segs.get(4);
            return catalogService.loadTable(bucketId, nsLevels, tableName)
                .flatMap(t -> {
                    String policyKey = "table:" + t.tableArn();
                    if (method == HttpMethod.PUT) {
                        return readJson(request).flatMap(body -> {
                            String resourcePolicy = body.has("resourcePolicy")
                                ? (body.get("resourcePolicy").isTextual()
                                    ? body.get("resourcePolicy").asText()
                                    : body.get("resourcePolicy").toString())
                                : body.toString();
                            resourcePolicies.put(policyKey, resourcePolicy);
                            return jsonOk(Map.of("tableARN", t.tableArn(), "resourcePolicy", resourcePolicy));
                        });
                    }
                    if (method == HttpMethod.GET) {
                        String existing = resourcePolicies.get(policyKey);
                        if (existing == null) {
                            return icebergError(HttpStatus.NOT_FOUND, "NotFoundException",
                                "No resource policy configured for table: " + t.name());
                        }
                        return jsonOk(Map.of("tableARN", t.tableArn(), "resourcePolicy", existing));
                    }
                    if (method == HttpMethod.DELETE) {
                        resourcePolicies.remove(policyKey);
                        return withCors(ServerResponse.noContent()).build();
                    }
                    return icebergError(HttpStatus.METHOD_NOT_ALLOWED, "NotAllowedException", "Unsupported method");
                });
        }

        // /tables/{tableBucketARN}/namespaces/{namespace}/tables/{name}/maintenance[/type] & maintenance-job-status
        if ((segs.size() == 6 || segs.size() == 7) && "namespaces".equals(segs.get(1)) && "tables".equals(segs.get(3))
                && ("maintenance".equals(segs.get(5)) || "maintenance-job-status".equals(segs.get(5)))) {
            String bucketId = segs.get(0);
            List<String> nsLevels = TableNamespace.parseRestNamespaceToken(segs.get(2));
            String tableName = segs.get(4);
            return catalogService.loadTable(bucketId, nsLevels, tableName)
                .flatMap(t -> {
                    if ("maintenance-job-status".equals(segs.get(5)) && method == HttpMethod.GET) {
                        return jsonOk(Map.of(
                            "tableARN", t.tableArn(),
                            "status", Map.of(
                                "icebergCompaction", Map.of("status", "Successful"),
                                "icebergSnapshotManagement", Map.of("status", "Successful"),
                                "icebergUnreferencedFileRemoval", Map.of("status", "Successful"))));
                    }
                    TableMaintenancePolicy current = perTableMaintenance.getOrDefault(
                        t.tableArn(), TableMaintenancePolicy.defaults());
                    if (method == HttpMethod.GET) {
                        return jsonOk(Map.of(
                            "tableARN", t.tableArn(),
                            "configuration", toMaintenanceMap(current)));
                    }
                    if (method == HttpMethod.PUT) {
                        return readJson(request).flatMap(body -> {
                            boolean snapEn = body.path("snapshotExpirationEnabled").asBoolean(current.snapshotExpirationEnabled());
                            int maxAgeH = body.path("maxSnapshotAgeHours").asInt(current.maxSnapshotAgeHours());
                            int minKeep = body.path("minSnapshotsToKeep").asInt(current.minSnapshotsToKeep());
                            boolean orphanEn = body.path("orphanFileCleanupEnabled").asBoolean(current.orphanFileCleanupEnabled());
                            int orphanAgeH = body.path("orphanMinAgeHours").asInt(current.orphanMinAgeHours());
                            TableMaintenancePolicy next = new TableMaintenancePolicy(
                                snapEn, maxAgeH, minKeep, orphanEn, orphanAgeH);
                            perTableMaintenance.put(t.tableArn(), next);
                            return jsonOk(Map.of("tableARN", t.tableArn(), "configuration", toMaintenanceMap(next)));
                        });
                    }
                    return icebergError(HttpStatus.METHOD_NOT_ALLOWED, "NotAllowedException", "Unsupported method");
                });
        }

        return icebergError(HttpStatus.NOT_FOUND, "NotFoundException", "Unknown AWS S3 Tables route");
    }

    // ── Helpers & Error Mapping ──

    private Map<String, Object> toS3TablesBucketMap(TableBucket b) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("name", b.name());
        m.put("arn", b.arn());
        m.put("warehouseS3Bucket", b.warehouseS3Bucket());
        m.put("createdAt", b.createdAt().toString());
        m.put("maintenancePolicy", toMaintenanceMap(b.maintenancePolicy()));
        return m;
    }

    private static Map<String, Object> toMaintenanceMap(TableMaintenancePolicy p) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("snapshotExpirationEnabled", p.snapshotExpirationEnabled());
        m.put("maxSnapshotAgeHours", p.maxSnapshotAgeHours());
        m.put("minSnapshotsToKeep", p.minSnapshotsToKeep());
        m.put("orphanFileCleanupEnabled", p.orphanFileCleanupEnabled());
        m.put("orphanMinAgeHours", p.orphanMinAgeHours());
        return m;
    }

    private Map<String, Object> toS3TablesTableMap(IcebergTable t, ServerRequest request) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("name", t.name());
        m.put("namespace", t.namespace());
        m.put("tableARN", t.tableArn());
        m.put("tableBucketARN", TableBucket.ARN_PREFIX + t.tableBucketName());
        m.put("type", "customer");
        m.put("format", "ICEBERG");
        m.put("versionToken", t.versionToken());
        m.put("metadataLocation", t.metadataLocation());
        m.put("warehouseLocation", t.location());
        m.put("currentSnapshotId", t.currentSnapshotId());
        m.put("lastUpdatedMillis", t.lastUpdatedMillis());
        m.put("icebergCatalogUri", resolveS3Endpoint(request) + stripTrailingSlash(properties.getIcebergBasePath()));
        m.put("metadata", IcebergRestPayloadMapper.toIcebergV2MetadataMap(t));
        return m;
    }

    private Mono<JsonNode> readJson(ServerRequest request) {
        return request.bodyToMono(String.class)
            .defaultIfEmpty("{}")
            .map(raw -> {
                try {
                    return MAPPER.readTree(raw.isBlank() ? "{}" : raw);
                } catch (Exception e) {
                    throw new IllegalArgumentException("Malformed JSON request body: " + e.getMessage());
                }
            });
    }

    private String resolveS3Endpoint(ServerRequest request) {
        if (properties.getPublicS3Endpoint() != null && !properties.getPublicS3Endpoint().isBlank()) {
            return stripTrailingSlash(properties.getPublicS3Endpoint().trim());
        }
        URI uri = request.uri();
        String scheme = uri.getScheme() == null ? "http" : uri.getScheme();
        String host = uri.getHost() == null ? "127.0.0.1" : uri.getHost();
        int port = uri.getPort();
        return port > 0 ? (scheme + "://" + host + ":" + port) : (scheme + "://" + host);
    }

    private static boolean wantsVendedCredentials(ServerRequest request) {
        String header = request.headers().firstHeader("X-Iceberg-Access-Delegation");
        return header != null && header.contains("vended-credentials");
    }

    private static String extractWarehouseBucketName(String rawWarehouse) {
        String trimmed = rawWarehouse == null ? "default-lake" : rawWarehouse.trim();
        if (trimmed.startsWith("s3://")) {
            String rest = trimmed.substring("s3://".length());
            int slash = rest.indexOf('/');
            trimmed = slash > 0 ? rest.substring(0, slash) : rest;
        }
        return TableBucket.extractBucketNameFromIdentifier(trimmed);
    }

    private static List<String> splitRawSegments(String rawSubPath) {
        if (rawSubPath == null || rawSubPath.isBlank() || "/".equals(rawSubPath)) {
            return List.of();
        }
        String clean = rawSubPath.startsWith("/") ? rawSubPath.substring(1) : rawSubPath;
        if (clean.endsWith("/")) {
            clean = clean.substring(0, clean.length() - 1);
        }
        if (clean.isEmpty()) {
            return List.of();
        }
        String[] parts = clean.split("/");
        List<String> out = new ArrayList<>(parts.length);
        for (String p : parts) {
            if (!p.isEmpty()) {
                out.add(URLDecoder.decode(p, StandardCharsets.UTF_8));
            }
        }
        return out;
    }

    private static Map<String, String> parseFormUrlEncoded(String raw) {
        Map<String, String> out = new LinkedHashMap<>();
        if (raw == null || raw.isBlank()) return out;
        for (String pair : raw.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0) {
                String k = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
                String v = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                out.put(k, v);
            }
        }
        return out;
    }

    private static String stripTrailingSlash(String s) {
        return (s != null && s.endsWith("/") && s.length() > 1) ? s.substring(0, s.length() - 1) : s;
    }

    private static ServerResponse.BodyBuilder withCors(ServerResponse.BodyBuilder builder) {
        return builder
            .header("Access-Control-Allow-Origin", "*")
            .header("Access-Control-Allow-Methods", "GET, HEAD, POST, PUT, DELETE, OPTIONS")
            .header("Access-Control-Allow-Headers",
                "Authorization, Content-Type, X-Iceberg-Access-Delegation, X-Amz-Date, X-Amz-Content-Sha256");
    }

    private static ServerResponse.HeadersBuilder<?> withCors(ServerResponse.HeadersBuilder<?> builder) {
        return builder
            .header("Access-Control-Allow-Origin", "*")
            .header("Access-Control-Allow-Methods", "GET, HEAD, POST, PUT, DELETE, OPTIONS")
            .header("Access-Control-Allow-Headers",
                "Authorization, Content-Type, X-Iceberg-Access-Delegation, X-Amz-Date, X-Amz-Content-Sha256");
    }

    private static Mono<ServerResponse> jsonOk(Object payload) {
        return withCors(ServerResponse.ok())
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(payload);
    }

    private static Mono<ServerResponse> icebergError(HttpStatus status, String type, String message) {
        Map<String, Object> err = new LinkedHashMap<>();
        err.put("message", message == null ? type : message);
        err.put("type", type);
        err.put("code", status.value());
        return withCors(ServerResponse.status(status))
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of("error", err, "message", err.get("message")));
    }

    private Mono<ServerResponse> mapError(Throwable ex) {
        if (ex instanceof UnauthorizedException) {
            return icebergError(HttpStatus.UNAUTHORIZED, "NotAuthorizedException", ex.getMessage());
        }
        if (ex instanceof TableCommitConflictException) {
            return icebergError(HttpStatus.CONFLICT, "CommitFailedException", ex.getMessage());
        }
        if (ex instanceof TableAlreadyExistsException
                || ex instanceof TableBucketAlreadyExistsException
                || ex instanceof TableNamespaceAlreadyExistsException) {
            return icebergError(HttpStatus.CONFLICT, "AlreadyExistsException", ex.getMessage());
        }
        if (ex instanceof TableBucketNotEmptyException || ex instanceof TableNamespaceNotEmptyException) {
            return icebergError(HttpStatus.CONFLICT, "NamespaceNotEmptyException", ex.getMessage());
        }
        if (ex instanceof TableNotFoundException) {
            return icebergError(HttpStatus.NOT_FOUND, "NoSuchTableException", ex.getMessage());
        }
        if (ex instanceof TableNamespaceNotFoundException) {
            return icebergError(HttpStatus.NOT_FOUND, "NoSuchNamespaceException", ex.getMessage());
        }
        if (ex instanceof TableBucketNotFoundException) {
            return icebergError(HttpStatus.NOT_FOUND, "NoSuchIcebergWarehouseException", ex.getMessage());
        }
        if (ex instanceof IllegalArgumentException || ex instanceof NumberFormatException) {
            return icebergError(HttpStatus.BAD_REQUEST, "BadRequestException", ex.getMessage());
        }
        return icebergError(HttpStatus.INTERNAL_SERVER_ERROR, "InternalServerException", ex.getMessage());
    }

    private static final class UnauthorizedException extends RuntimeException {
        UnauthorizedException(String message) {
            super(message);
        }
    }
}
