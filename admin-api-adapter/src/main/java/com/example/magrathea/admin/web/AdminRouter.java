package com.example.magrathea.admin.web;

import com.example.magrathea.admin.application.port.AdminBackendStatusProvider;
import com.example.magrathea.admin.application.port.AdminClusterMembershipProvider;
import com.example.magrathea.admin.application.port.AdminMultipartExpiryPolicyProvider;
import com.example.magrathea.admin.application.port.AdminOperationalReportProvider;
import com.example.magrathea.admin.application.port.AdminReadinessContributor;
import com.example.magrathea.admin.application.port.AdminS3AccessControlProvider;
import com.example.magrathea.admin.application.port.AdminS3KeyManagementProvider;
import com.example.magrathea.admin.security.ScopedAdminTokenService;
import com.example.magrathea.storageengine.application.port.BucketCapacityPort;
import com.example.magrathea.storageengine.application.port.DiskSetCatalog;
import com.example.magrathea.storageengine.application.port.StorageDeviceCatalog;
import com.example.magrathea.storageengine.application.port.StoragePolicyCatalog;
import com.example.magrathea.storageengine.domain.valueobject.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.springframework.web.reactive.function.server.RequestPredicates.DELETE;
import static org.springframework.web.reactive.function.server.RequestPredicates.GET;
import static org.springframework.web.reactive.function.server.RequestPredicates.POST;
import static org.springframework.web.reactive.function.server.RequestPredicates.PUT;
import static org.springframework.web.reactive.function.server.RouterFunctions.route;

@Configuration
public class AdminRouter {

    private static final String STORAGE_POLICY_CATALOG = "storage-policy-catalog";
    private static final String STORAGE_DEVICE_CATALOG = "storage-device-catalog";
    private static final String DISK_SET_CATALOG = "disk-set-catalog";

    private final ObjectProvider<StoragePolicyCatalog> storagePolicyCatalog;
    private final ObjectProvider<StorageDeviceCatalog> storageDeviceCatalog;
    private final ObjectProvider<DiskSetCatalog> diskSetCatalog;
    private final ObjectProvider<BucketCapacityPort> bucketCapacity;
    private final ObjectProvider<AdminBackendStatusProvider> backendStatusProvider;
    private final ObjectProvider<AdminOperationalReportProvider> reportProviders;
    private final ObjectProvider<AdminS3KeyManagementProvider> keyManagementProvider;
    private final ObjectProvider<AdminReadinessContributor> readinessContributors;
    private final ObjectProvider<AdminMultipartExpiryPolicyProvider> expiryPolicyProvider;
    private final ObjectProvider<AdminS3AccessControlProvider> accessControlProvider;
    private final ObjectProvider<AdminClusterMembershipProvider> clusterMembershipProvider;
    private ObjectProvider<ScopedAdminTokenService> scopedTokenServices;

    public AdminRouter(
            ObjectProvider<StoragePolicyCatalog> storagePolicyCatalog,
            ObjectProvider<StorageDeviceCatalog> storageDeviceCatalog,
            ObjectProvider<DiskSetCatalog> diskSetCatalog) {
        this(storagePolicyCatalog, storageDeviceCatalog, diskSetCatalog,
            null, null, null, null, null);
    }

    public AdminRouter(
            ObjectProvider<StoragePolicyCatalog> storagePolicyCatalog,
            ObjectProvider<StorageDeviceCatalog> storageDeviceCatalog,
            ObjectProvider<DiskSetCatalog> diskSetCatalog,
            ObjectProvider<BucketCapacityPort> bucketCapacity) {
        this(storagePolicyCatalog, storageDeviceCatalog, diskSetCatalog,
            bucketCapacity, null, null, null, null);
    }

    public AdminRouter(
            ObjectProvider<StoragePolicyCatalog> storagePolicyCatalog,
            ObjectProvider<StorageDeviceCatalog> storageDeviceCatalog,
            ObjectProvider<DiskSetCatalog> diskSetCatalog,
            ObjectProvider<BucketCapacityPort> bucketCapacity,
            ObjectProvider<AdminBackendStatusProvider> backendStatusProvider,
            ObjectProvider<AdminOperationalReportProvider> reportProviders) {
        this(storagePolicyCatalog, storageDeviceCatalog, diskSetCatalog, bucketCapacity,
            backendStatusProvider, reportProviders, null, null);
    }

    public AdminRouter(
            ObjectProvider<StoragePolicyCatalog> storagePolicyCatalog,
            ObjectProvider<StorageDeviceCatalog> storageDeviceCatalog,
            ObjectProvider<DiskSetCatalog> diskSetCatalog,
            ObjectProvider<BucketCapacityPort> bucketCapacity,
            ObjectProvider<AdminBackendStatusProvider> backendStatusProvider,
            ObjectProvider<AdminOperationalReportProvider> reportProviders,
            ObjectProvider<AdminS3KeyManagementProvider> keyManagementProvider) {
        this(storagePolicyCatalog, storageDeviceCatalog, diskSetCatalog, bucketCapacity,
            backendStatusProvider, reportProviders, keyManagementProvider, null, null);
    }

    public AdminRouter(
            ObjectProvider<StoragePolicyCatalog> storagePolicyCatalog,
            ObjectProvider<StorageDeviceCatalog> storageDeviceCatalog,
            ObjectProvider<DiskSetCatalog> diskSetCatalog,
            ObjectProvider<BucketCapacityPort> bucketCapacity,
            ObjectProvider<AdminBackendStatusProvider> backendStatusProvider,
            ObjectProvider<AdminOperationalReportProvider> reportProviders,
            ObjectProvider<AdminS3KeyManagementProvider> keyManagementProvider,
            ObjectProvider<AdminReadinessContributor> readinessContributors) {
        this(storagePolicyCatalog, storageDeviceCatalog, diskSetCatalog, bucketCapacity,
            backendStatusProvider, reportProviders, keyManagementProvider,
            readinessContributors, null);
    }

    public AdminRouter(
            ObjectProvider<StoragePolicyCatalog> storagePolicyCatalog,
            ObjectProvider<StorageDeviceCatalog> storageDeviceCatalog,
            ObjectProvider<DiskSetCatalog> diskSetCatalog,
            ObjectProvider<BucketCapacityPort> bucketCapacity,
            ObjectProvider<AdminBackendStatusProvider> backendStatusProvider,
            ObjectProvider<AdminOperationalReportProvider> reportProviders,
            ObjectProvider<AdminS3KeyManagementProvider> keyManagementProvider,
            ObjectProvider<AdminReadinessContributor> readinessContributors,
            ObjectProvider<AdminMultipartExpiryPolicyProvider> expiryPolicyProvider) {
        this(storagePolicyCatalog, storageDeviceCatalog, diskSetCatalog, bucketCapacity,
            backendStatusProvider, reportProviders, keyManagementProvider,
            readinessContributors, expiryPolicyProvider, null);
    }

    public AdminRouter(
            ObjectProvider<StoragePolicyCatalog> storagePolicyCatalog,
            ObjectProvider<StorageDeviceCatalog> storageDeviceCatalog,
            ObjectProvider<DiskSetCatalog> diskSetCatalog,
            ObjectProvider<BucketCapacityPort> bucketCapacity,
            ObjectProvider<AdminBackendStatusProvider> backendStatusProvider,
            ObjectProvider<AdminOperationalReportProvider> reportProviders,
            ObjectProvider<AdminS3KeyManagementProvider> keyManagementProvider,
            ObjectProvider<AdminReadinessContributor> readinessContributors,
            ObjectProvider<AdminMultipartExpiryPolicyProvider> expiryPolicyProvider,
            ObjectProvider<AdminS3AccessControlProvider> accessControlProvider) {
        this(storagePolicyCatalog, storageDeviceCatalog, diskSetCatalog, bucketCapacity,
            backendStatusProvider, reportProviders, keyManagementProvider,
            readinessContributors, expiryPolicyProvider, accessControlProvider, null);
    }

    @Autowired
    public AdminRouter(
            ObjectProvider<StoragePolicyCatalog> storagePolicyCatalog,
            ObjectProvider<StorageDeviceCatalog> storageDeviceCatalog,
            ObjectProvider<DiskSetCatalog> diskSetCatalog,
            ObjectProvider<BucketCapacityPort> bucketCapacity,
            ObjectProvider<AdminBackendStatusProvider> backendStatusProvider,
            ObjectProvider<AdminOperationalReportProvider> reportProviders,
            ObjectProvider<AdminS3KeyManagementProvider> keyManagementProvider,
            ObjectProvider<AdminReadinessContributor> readinessContributors,
            ObjectProvider<AdminMultipartExpiryPolicyProvider> expiryPolicyProvider,
            ObjectProvider<AdminS3AccessControlProvider> accessControlProvider,
            ObjectProvider<AdminClusterMembershipProvider> clusterMembershipProvider) {
        this.storagePolicyCatalog = storagePolicyCatalog;
        this.storageDeviceCatalog = storageDeviceCatalog;
        this.diskSetCatalog = diskSetCatalog;
        this.bucketCapacity = bucketCapacity;
        this.backendStatusProvider = backendStatusProvider;
        this.reportProviders = reportProviders;
        this.keyManagementProvider = keyManagementProvider;
        this.readinessContributors = readinessContributors;
        this.expiryPolicyProvider = expiryPolicyProvider;
        this.accessControlProvider = accessControlProvider;
        this.clusterMembershipProvider = clusterMembershipProvider;
    }

    @Autowired(required = false)
    public void setScopedTokenServices(ObjectProvider<ScopedAdminTokenService> scopedTokenServices) {
        this.scopedTokenServices = scopedTokenServices;
    }

    public RouterFunction<ServerResponse> adminRoutes() {
        return route(GET("/admin/health"), this::health)
            .andRoute(GET("/admin/live"), this::live)
            .andRoute(GET("/admin/ready"), this::ready)
            .andRoute(GET("/admin/backend-status"), this::backendStatus)
            .andRoute(GET("/admin/storage-policies"), this::listStoragePolicies)
            .andRoute(GET("/admin/storage-policies/{id}"), this::getStoragePolicy)
            .andRoute(POST("/admin/storage-policies/validate"), this::validateStoragePolicy)
            .andRoute(POST("/admin/storage-policies"), this::readOnlyMutation)
            .andRoute(PUT("/admin/storage-policies/{id}"), this::readOnlyMutation)
            .andRoute(DELETE("/admin/storage-policies/{id}"), this::readOnlyMutation)
            .andRoute(GET("/admin/storage-devices"), this::listStorageDevices)
            .andRoute(GET("/admin/storage-devices/{id}"), this::getStorageDevice)
            .andRoute(GET("/admin/disk-sets"), this::listDiskSets)
            .andRoute(GET("/admin/disk-sets/{id}"), this::getDiskSet)
            .andRoute(PUT("/admin/buckets/{bucket}/quota"), this::configureBucketQuota)
            .andRoute(GET("/admin/buckets/{bucket}/capacity"), this::getBucketCapacity)
            .andRoute(GET("/admin/reports/recovery"), request -> operationalReport(request, "recovery"))
            .andRoute(GET("/admin/reports/garbage-collection"), request -> operationalReport(request, "garbage-collection"))
            .andRoute(GET("/admin/reports/scrub"), request -> operationalReport(request, "scrub"))
            .andRoute(GET("/admin/reports/audit"), request -> operationalReport(request, "audit"))
            .andRoute(GET("/admin/reports/metrics"), request -> operationalReport(request, "metrics"))
            .andRoute(GET("/admin/reports/traces"), request -> operationalReport(request, "traces"))
            .andRoute(GET("/admin/security/s3-keys"), this::s3KeyStatus)
            .andRoute(POST("/admin/security/s3-keys/rotate"), this::rotateS3Key)
            .andRoute(GET("/admin/security/access-keys"), this::listAccessKeys)
            .andRoute(POST("/admin/security/access-keys"), this::createAccessKey)
            .andRoute(PUT("/admin/security/access-keys/{accessKey}/grants"), this::updateAccessKeyGrants)
            .andRoute(DELETE("/admin/security/access-keys/{accessKey}"), this::revokeAccessKey)
            .andRoute(GET("/admin/security/users"), this::listUsers)
            .andRoute(POST("/admin/security/users"), this::createUser)
            .andRoute(PUT("/admin/security/users/{username}/password"), this::updateUserPassword)
            .andRoute(DELETE("/admin/security/users/{username}"), this::revokeUser)
            .andRoute(POST("/admin/security/session"), this::authenticateSession)
            .andRoute(GET("/admin/expiry-policy"), this::expiryPolicyStatus)
            .andRoute(POST("/admin/expiry-policy"), this::commitExpiryPolicy)
            .andRoute(GET("/admin/cluster/membership"), this::clusterMembershipStatus)
            .andRoute(POST("/admin/cluster/membership"), this::applyClusterMembershipTransition);
    }

    /** The production Admin Control Plane route boundary, grouped by path family. */
    public static List<AdminRoute> routeInventory() {
        return List.of(
            new AdminRoute("GET", "/admin/health", "API metadata"),
            new AdminRoute("GET", "/admin/live", "liveness"),
            new AdminRoute("GET", "/admin/ready", "readiness"),
            new AdminRoute("GET", "/admin/backend-status", "backend and configuration status"),
            new AdminRoute("GET, POST", "/admin/storage-policies", "read catalog or reject mutation"),
            new AdminRoute("GET, PUT, DELETE", "/admin/storage-policies/{id}", "read catalog item or reject mutation"),
            new AdminRoute("POST", "/admin/storage-policies/validate", "non-persistent validation"),
            new AdminRoute("GET", "/admin/storage-devices", "read device catalog"),
            new AdminRoute("GET", "/admin/storage-devices/{id}", "read device catalog item"),
            new AdminRoute("GET", "/admin/disk-sets", "read disk-set catalog"),
            new AdminRoute("GET", "/admin/disk-sets/{id}", "read disk-set catalog item"),
            new AdminRoute("GET", "/admin/buckets/{bucket}/capacity", "capacity accounting"),
            new AdminRoute("PUT", "/admin/buckets/{bucket}/quota", "quota administration"),
            new AdminRoute("GET", "/admin/reports/recovery", "recovery report or unavailable"),
            new AdminRoute("GET", "/admin/reports/garbage-collection", "GC report or unavailable"),
            new AdminRoute("GET", "/admin/reports/scrub", "scrub report or unavailable"),
            new AdminRoute("GET", "/admin/reports/audit", "audit report or unavailable"),
            new AdminRoute("GET", "/admin/reports/metrics", "metrics report or unavailable"),
            new AdminRoute("GET", "/admin/reports/traces", "trace report or unavailable"),
            new AdminRoute("GET", "/admin/security/s3-keys", "local S3 key status or unavailable"),
            new AdminRoute("POST", "/admin/security/s3-keys/rotate", "rotate local S3 key or unavailable"),
            new AdminRoute("GET, POST", "/admin/security/access-keys", "S3 access-key administration or unavailable"),
            new AdminRoute("PUT", "/admin/security/access-keys/{accessKey}/grants", "S3 access-key grant update or unavailable"),
            new AdminRoute("DELETE", "/admin/security/access-keys/{accessKey}", "S3 access-key revocation or unavailable"),
            new AdminRoute("GET, POST", "/admin/security/users", "human user administration or unavailable"),
            new AdminRoute("PUT", "/admin/security/users/{username}/password", "human user password reset or unavailable"),
            new AdminRoute("DELETE", "/admin/security/users/{username}", "human user revocation or unavailable"),
            new AdminRoute("POST", "/admin/security/session", "console session authentication or unavailable"),
            new AdminRoute("GET", "/admin/expiry-policy", "consensus expiry policy status or unavailable"),
            new AdminRoute("POST", "/admin/expiry-policy", "commit consensus expiry policy or unavailable"),
            new AdminRoute("GET, POST", "/admin/cluster/membership", "cluster membership administration or unavailable"));
    }

    private AdminClusterMembershipProvider clusterMembershipProviderIfConfigured() {
        return clusterMembershipProvider == null ? null : clusterMembershipProvider.getIfAvailable();
    }

    private Mono<ServerResponse> clusterMembershipStatus(ServerRequest request) {
        AdminClusterMembershipProvider provider = clusterMembershipProviderIfConfigured();
        if (provider == null) {
            return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of(
                    "error", "report-unavailable",
                    "surface", "cluster-membership",
                    "message", "Cluster membership control plane is not configured on this single-node runtime",
                    "path", request.path()));
        }
        return provider.status()
            .flatMap(status -> ok(Map.of(
                "topologyEpoch", status.topologyEpoch(),
                "policyEpoch", status.policyEpoch(),
                "totalVoters", status.totalVoters(),
                "activePlacementVoters", status.activePlacementVoters(),
                "decommissioningDrainObligations", status.decommissioningDrainObligations(),
                "voters", status.voters(),
                "_links", Map.of(
                    "self", link("/admin/cluster/membership"),
                    "transition", link("/admin/cluster/membership", "POST")))));
    }

    private Mono<ServerResponse> applyClusterMembershipTransition(ServerRequest request) {
        AdminClusterMembershipProvider provider = clusterMembershipProviderIfConfigured();
        if (provider == null) {
            return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of(
                    "error", "report-unavailable",
                    "surface", "cluster-membership",
                    "message", "Cluster membership control plane is not configured on this single-node runtime",
                    "path", request.path()));
        }
        return request.bodyToMono(AdminClusterMembershipProvider.MembershipTransitionCommand.class)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("Request body is required")))
            .flatMap(provider::applyTransition)
            .flatMap(outcome -> ok(Map.of(
                "action", outcome.action(),
                "topologyEpoch", outcome.topologyEpoch(),
                "totalVoters", outcome.totalVoters(),
                "activePlacementVoters", outcome.activePlacementVoters(),
                "rebalancedObjects", outcome.rebalancedObjects(),
                "remainingDecommissioningObligations", outcome.remainingDecommissioningObligations(),
                "voters", outcome.voters(),
                "_links", Map.of("self", link("/admin/cluster/membership")))))
            .onErrorResume(IllegalArgumentException.class,
                err -> badRequest("invalid-cluster-membership-request", err.getMessage(), request.path()))
            .onErrorResume(IllegalStateException.class,
                err -> ServerResponse.status(HttpStatus.CONFLICT)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(Map.of(
                        "error", "cluster-membership-conflict",
                        "message", err.getMessage() == null ? "Membership transition rejected" : err.getMessage(),
                        "path", request.path())));
    }

    private AdminS3AccessControlProvider accessControlProviderIfConfigured() {
        return accessControlProvider == null ? null : accessControlProvider.getIfAvailable();
    }

    private Mono<ServerResponse> listAccessKeys(ServerRequest request) {
        AdminS3AccessControlProvider provider = accessControlProviderIfConfigured();
        if (provider == null) {
            return accessControlUnavailable(request.path());
        }
        return provider.listAccessKeys()
            .flatMap(inventory -> ok(Map.of(
                "durableMutationSupported", inventory.durableMutationSupported(),
                "count", inventory.accessKeys().size(),
                "accessKeys", inventory.accessKeys(),
                "_links", Map.of(
                    "self", link("/admin/security/access-keys"),
                    "create", link("/admin/security/access-keys", "POST")))))
            .onErrorResume(error -> accessControlError(error, request.path()));
    }

    private Mono<ServerResponse> createAccessKey(ServerRequest request) {
        AdminS3AccessControlProvider provider = accessControlProviderIfConfigured();
        if (provider == null) {
            return accessControlUnavailable(request.path());
        }
        return request.bodyToMono(CreateAccessKeyCommand.class)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("Request body is required")))
            .flatMap(cmd -> provider.createAccessKey(new AdminS3AccessControlProvider.CreateAccessKeyRequest(
                cmd.principal(),
                cmd.accessKey(),
                cmd.grants() == null ? List.of() : cmd.grants().stream()
                    .map(g -> new AdminS3AccessControlProvider.BucketGrant(g.bucket(), g.keyPrefix(), g.permission()))
                    .toList())))
            .flatMap(created -> ServerResponse.status(HttpStatus.CREATED)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of(
                    "accessKey", created.accessKey(),
                    "secretKey", created.secretKey(),
                    "principal", created.principal(),
                    "rules", created.rules(),
                    "_links", Map.of(
                        "collection", link("/admin/security/access-keys"),
                        "grants", link("/admin/security/access-keys/" + created.accessKey() + "/grants", "PUT"),
                        "revoke", link("/admin/security/access-keys/" + created.accessKey(), "DELETE")))))
            .onErrorResume(IllegalArgumentException.class,
                error -> badRequest("invalid-access-key-request", error.getMessage(), request.path()))
            .onErrorResume(error -> accessControlError(error, request.path()));
    }

    private Mono<ServerResponse> updateAccessKeyGrants(ServerRequest request) {
        AdminS3AccessControlProvider provider = accessControlProviderIfConfigured();
        if (provider == null) {
            return accessControlUnavailable(request.path());
        }
        String accessKey = request.pathVariable("accessKey");
        return request.bodyToMono(UpdateGrantsCommand.class)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("Request body is required")))
            .flatMap(cmd -> provider.updateGrants(
                accessKey,
                cmd.grants() == null ? List.of() : cmd.grants().stream()
                    .map(g -> new AdminS3AccessControlProvider.BucketGrant(g.bucket(), g.keyPrefix(), g.permission()))
                    .toList()))
            .flatMap(this::ok)
            .onErrorResume(IllegalArgumentException.class,
                error -> badRequest("invalid-access-key-grants", error.getMessage(), request.path()))
            .onErrorResume(error -> accessControlError(error, request.path()));
    }

    private Mono<ServerResponse> revokeAccessKey(ServerRequest request) {
        AdminS3AccessControlProvider provider = accessControlProviderIfConfigured();
        if (provider == null) {
            return accessControlUnavailable(request.path());
        }
        String accessKey = request.pathVariable("accessKey");
        return provider.revokeAccessKey(accessKey)
            .flatMap(this::ok)
            .onErrorResume(IllegalArgumentException.class,
                error -> notFound("access-key-not-found", error.getMessage(), request.path(),
                    Map.of("collection", link("/admin/security/access-keys"))))
            .onErrorResume(error -> accessControlError(error, request.path()));
    }

    private Mono<ServerResponse> listUsers(ServerRequest request) {
        AdminS3AccessControlProvider provider = accessControlProviderIfConfigured();
        if (provider == null) {
            return accessControlUnavailable(request.path());
        }
        return provider.listUsers()
            .flatMap(inventory -> ok(Map.of(
                "durableMutationSupported", inventory.durableMutationSupported(),
                "quickConnectAvailable", inventory.quickConnectAvailable(),
                "quickConnectPrincipal", inventory.quickConnectPrincipal(),
                "count", inventory.users().size(),
                "users", inventory.users(),
                "_links", Map.of(
                    "self", link("/admin/security/users"),
                    "create", link("/admin/security/users", "POST"),
                    "session", link("/admin/security/session", "POST")))))
            .onErrorResume(error -> accessControlError(error, request.path()));
    }

    private Mono<ServerResponse> createUser(ServerRequest request) {
        AdminS3AccessControlProvider provider = accessControlProviderIfConfigured();
        if (provider == null) {
            return accessControlUnavailable(request.path());
        }
        return request.bodyToMono(CreateUserCommand.class)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("Request body is required")))
            .flatMap(cmd -> provider.createUser(new AdminS3AccessControlProvider.CreateUserRequest(
                cmd.username(),
                cmd.password(),
                cmd.grants() == null ? List.of() : cmd.grants().stream()
                    .map(g -> new AdminS3AccessControlProvider.BucketGrant(g.bucket(), g.keyPrefix(), g.permission()))
                    .toList())))
            .flatMap(user -> ServerResponse.status(HttpStatus.CREATED)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of(
                    "username", user.username(),
                    "principal", user.principal(),
                    "revoked", user.revoked(),
                    "mutable", user.mutable(),
                    "rules", user.rules(),
                    "_links", Map.of(
                        "collection", link("/admin/security/users"),
                        "password", link("/admin/security/users/" + user.username() + "/password", "PUT"),
                        "grants", link("/admin/security/access-keys/" + user.username() + "/grants", "PUT"),
                        "revoke", link("/admin/security/users/" + user.username(), "DELETE")))))
            .onErrorResume(IllegalArgumentException.class,
                error -> badRequest("invalid-user-request", error.getMessage(), request.path()))
            .onErrorResume(error -> accessControlError(error, request.path()));
    }

    private Mono<ServerResponse> updateUserPassword(ServerRequest request) {
        AdminS3AccessControlProvider provider = accessControlProviderIfConfigured();
        if (provider == null) {
            return accessControlUnavailable(request.path());
        }
        String username = request.pathVariable("username");
        return request.bodyToMono(UpdatePasswordCommand.class)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("Request body is required")))
            .flatMap(cmd -> provider.updateUserPassword(username, cmd.password()))
            .flatMap(this::ok)
            .onErrorResume(IllegalArgumentException.class,
                error -> badRequest("invalid-user-password", error.getMessage(), request.path()))
            .onErrorResume(error -> accessControlError(error, request.path()));
    }

    private Mono<ServerResponse> revokeUser(ServerRequest request) {
        AdminS3AccessControlProvider provider = accessControlProviderIfConfigured();
        if (provider == null) {
            return accessControlUnavailable(request.path());
        }
        String username = request.pathVariable("username");
        return provider.revokeUser(username)
            .flatMap(this::ok)
            .onErrorResume(IllegalArgumentException.class,
                error -> notFound("user-not-found", error.getMessage(), request.path(),
                    Map.of("collection", link("/admin/security/users"))))
            .onErrorResume(error -> accessControlError(error, request.path()));
    }

    private Mono<ServerResponse> authenticateSession(ServerRequest request) {
        AdminS3AccessControlProvider provider = accessControlProviderIfConfigured();
        if (provider == null) {
            return accessControlUnavailable(request.path());
        }
        return request.bodyToMono(ConsoleLoginCommand.class)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("Request body is required")))
            .flatMap(cmd -> provider.authenticateSession(new AdminS3AccessControlProvider.ConsoleLoginRequest(
                cmd.username(),
                cmd.password(),
                Boolean.TRUE.equals(cmd.quickConnect())))
                .flatMap(session -> {
                    Map<String, Object> body = new LinkedHashMap<>();
                    body.put("authenticated", true);
                    body.put("accountType", session.accountType());
                    body.put("principal", session.principal());
                    body.put("accessKey", session.accessKey());
                    body.put("secretKey", session.secretKey());
                    body.put("region", session.region());
                    body.put("rules", session.rules());
                    ScopedAdminTokenService tokenSvc = scopedTokenServices != null
                        ? scopedTokenServices.getIfAvailable() : null;
                    if (tokenSvc != null) {
                        java.time.Duration ttl = cmd.ttlSeconds() != null
                            ? java.time.Duration.ofSeconds(cmd.ttlSeconds()) : null;
                        ScopedAdminTokenService.IssuedAdminToken issued = tokenSvc.issueToken(
                            session.principal(), cmd.scopes(), ttl);
                        body.put("adminToken", issued.token());
                        body.put("adminTokenId", issued.tokenId());
                        body.put("adminTokenScopes", issued.scopes());
                        body.put("adminTokenExpiresAt", issued.expiresAt().toString());
                    }
                    return ok(body);
                }))
            .onErrorResume(SecurityException.class, error ->
                ServerResponse.status(HttpStatus.UNAUTHORIZED)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(errorBody("invalid-console-credentials",
                        safeMessage(error), request.path(), adminLinks())))
            .onErrorResume(IllegalArgumentException.class,
                error -> badRequest("invalid-console-login", error.getMessage(), request.path()))
            .onErrorResume(error -> accessControlError(error, request.path()));
    }

    private Mono<ServerResponse> accessControlUnavailable(String path) {
        return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(errorBody("s3-access-control-provider-not-configured",
                "Local S3 access-control provider is not configured", path, adminLinks()));
    }

    private Mono<ServerResponse> accessControlError(Throwable error, String path) {
        return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(errorBody("s3-access-control-unavailable",
                safeMessage(error), path,
                Map.of("availability", "unavailable"), adminLinks()));
    }

    private AdminMultipartExpiryPolicyProvider expiryPolicyProviderIfConfigured() {
        return expiryPolicyProvider == null ? null : expiryPolicyProvider.getIfAvailable();
    }

    private Mono<ServerResponse> expiryPolicyStatus(ServerRequest request) {
        AdminMultipartExpiryPolicyProvider provider = expiryPolicyProviderIfConfigured();
        if (provider == null) {
            return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(errorBody("expiry-policy-surface-not-configured",
                    "The cluster multipart expiry policy surface is not configured",
                    request.path(), adminLinks()));
        }
        return provider.status().flatMap(this::ok);
    }

    private Mono<ServerResponse> commitExpiryPolicy(ServerRequest request) {
        AdminMultipartExpiryPolicyProvider provider = expiryPolicyProviderIfConfigured();
        if (provider == null) {
            return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(errorBody("expiry-policy-surface-not-configured",
                    "The cluster multipart expiry policy surface is not configured",
                    request.path(), adminLinks()));
        }
        return request.bodyToMono(String.class)
            .defaultIfEmpty("{}")
            .flatMap(body -> {
                int version;
                long idleAgeSeconds;
                try {
                    var node = new tools.jackson.databind.ObjectMapper()
                        .readTree(body);
                    version = node.path("policyVersion").asInt(-1);
                    idleAgeSeconds = node.path("idleAgeSeconds").asLong(-1);
                } catch (RuntimeException failure) {
                    version = -1;
                    idleAgeSeconds = -1;
                }
                if (version < 1 || idleAgeSeconds < 1 || idleAgeSeconds > 315_360_000L) {
                    return badRequest("invalid-expiry-policy-proposal",
                            "policyVersion must be >= 1 and idleAgeSeconds must be a positive, bounded second count",
                            request.path());
                }
                return provider.commit(version, idleAgeSeconds).flatMap(this::ok);
            });
    }

    private Mono<ServerResponse> backendStatus(ServerRequest request) {
        AdminBackendStatusProvider provider = backendStatusProvider == null
            ? null : backendStatusProvider.getIfAvailable();
        if (provider == null) {
            return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(errorBody("backend-status-provider-not-configured",
                    "Backend status provider is not configured", request.path(), adminLinks()));
        }
        return provider.backendStatus().flatMap(this::ok);
    }

    private Mono<ServerResponse> operationalReport(ServerRequest request, String reportType) {
        AdminOperationalReportProvider provider = reportProviders == null ? null
            : reportProviders.orderedStream()
                .filter(candidate -> reportType.equals(candidate.reportType()))
                .findFirst()
                .orElse(null);
        if (provider == null) {
            return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(errorBody("report-provider-not-configured",
                    "No real operational report provider is configured for " + reportType,
                    request.path(),
                    Map.of("reportType", reportType, "availability", "not-configured"),
                    adminLinks()));
        }
        return provider.report().flatMap(this::ok);
    }

    private Mono<ServerResponse> s3KeyStatus(ServerRequest request) {
        AdminS3KeyManagementProvider provider = keyManagementProvider == null
            ? null : keyManagementProvider.getIfAvailable();
        if (provider == null) {
            return keyManagementUnavailable(request.path());
        }
        return provider.status().flatMap(status -> ok(toKeyStatusMap(status)))
            .onErrorResume(error -> keyManagementError(error, request.path()));
    }

    private Mono<ServerResponse> rotateS3Key(ServerRequest request) {
        AdminS3KeyManagementProvider provider = keyManagementProvider == null
            ? null : keyManagementProvider.getIfAvailable();
        if (provider == null) {
            return keyManagementUnavailable(request.path());
        }
        return provider.rotate().flatMap(status -> ok(toKeyStatusMap(status)))
            .onErrorResume(error -> keyManagementError(error, request.path()));
    }

    private Map<String, Object> toKeyStatusMap(AdminS3KeyManagementProvider.KeyStatus status) {
        return Map.of(
            "provider", status.provider(),
            "algorithm", status.algorithm(),
            "envelopeVersion", status.envelopeVersion(),
            "currentKeyId", status.currentKeyId(),
            "decryptKeyCount", status.decryptKeyCount(),
            "rotationGeneration", status.rotationGeneration(),
            "rotationSupported", status.rotationSupported(),
            "_links", Map.of(
                "self", link("/admin/security/s3-keys"),
                "rotate", link("/admin/security/s3-keys/rotate", "POST")));
    }

    private Mono<ServerResponse> keyManagementUnavailable(String path) {
        return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(errorBody("s3-key-management-provider-not-configured",
                "Local S3 key-management provider is not configured", path, adminLinks()));
    }

    private Mono<ServerResponse> keyManagementError(Throwable error, String path) {
        return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(errorBody("s3-key-management-unavailable",
                "Local S3 key-management operation failed", path,
                Map.of("availability", "unavailable"), adminLinks()));
    }

    private Mono<ServerResponse> health(ServerRequest request) {
        return ok(Map.of(
            "status", "ok",
            "message", "Admin API running",
            "mode", "configuration-as-code",
            "_links", adminLinks()));
    }

    private Mono<ServerResponse> live(ServerRequest request) {
        return ok(Map.of(
            "status", "ok",
            "probe", "liveness",
            "message", "Admin API process is live",
            "_links", adminLinks()));
    }

    private Mono<ServerResponse> ready(ServerRequest request) {
        StoragePolicyCatalog policies = storagePolicyCatalog.getIfAvailable();
        StorageDeviceCatalog devices = storageDeviceCatalog.getIfAvailable();
        DiskSetCatalog diskSets = diskSetCatalog.getIfAvailable();

        List<Mono<Map<String, Object>>> checks = new ArrayList<>();
        checks.add(readinessComponent(STORAGE_POLICY_CATALOG, policies,
                policies == null ? Mono.empty() : policies.findAll().count()));
        checks.add(readinessComponent(STORAGE_DEVICE_CATALOG, devices,
                devices == null ? Mono.empty() : devices.findAll().count()));
        checks.add(readinessComponent(DISK_SET_CATALOG, diskSets,
                diskSets == null ? Mono.empty() : diskSets.findAll().count()));
        if (readinessContributors != null) {
            readinessContributors.orderedStream()
                    .map(this::readinessContribution)
                    .forEach(checks::add);
        }

        return Flux.concat(checks).collectList().flatMap(components -> {
            boolean ready = components.stream()
                    .allMatch(component -> "ready".equals(component.get("status")));
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("status", ready ? "ready" : "not-ready");
            body.put("probe", "readiness");
            body.put("mode", "configuration-as-code");
            body.put("components", components);
            body.put("_links", adminLinks());
            return ServerResponse.status(ready ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body);
        });
    }

    private Mono<Map<String, Object>> readinessContribution(
            AdminReadinessContributor contributor) {
        return Mono.defer(contributor::readiness)
                .map(assessment -> {
                    Map<String, Object> component = new LinkedHashMap<>();
                    component.putAll(assessment.evidence());
                    component.put("name", contributor.componentName());
                    component.put("status", assessment.status());
                    component.put("reason", assessment.reason());
                    return Map.copyOf(component);
                })
                .onErrorReturn(Map.of(
                        "name", contributor.componentName(),
                        "status", "unavailable",
                        "reason", "READINESS_CONTRIBUTOR_UNAVAILABLE"));
    }

    private Mono<Map<String, Object>> readinessComponent(String name, Object catalog, Mono<Long> itemCount) {
        if (catalog == null) {
            Map<String, Object> component = new LinkedHashMap<>();
            component.put("name", name);
            component.put("status", "not-configured");
            component.put("reason", "Required catalog bean is not configured");
            return Mono.just(component);
        }
        return itemCount
            .map(count -> {
                Map<String, Object> component = new LinkedHashMap<>();
                component.put("name", name);
                component.put("status", "ready");
                component.put("items", count);
                return component;
            })
            .onErrorResume(error -> {
                Map<String, Object> component = new LinkedHashMap<>();
                component.put("name", name);
                component.put("status", "unavailable");
                component.put("reason", error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage());
                return Mono.just(component);
            });
    }

    private Mono<ServerResponse> listStoragePolicies(ServerRequest request) {
        return Mono.defer(() -> {
            StoragePolicyCatalog catalog = storagePolicyCatalog.getIfAvailable();
            if (catalog == null) {
                return notConfigured(STORAGE_POLICY_CATALOG, "/admin/storage-policies");
            }
            return catalog.findAll()
                .collectList()
                .flatMap(allPolicies -> {
                    List<Map<String, Object>> items = allPolicies.stream()
                        .map(policy -> toPolicyMap(policy, null, allPolicies))
                        .toList();
                    return ok(collectionResponse("storagePolicies", items,
                        Map.of(
                            "self", link("/admin/storage-policies"),
                            "validate", link("/admin/storage-policies/validate", "POST"),
                            "admin", link("/admin/health"))));
                });
        }).onErrorResume(error -> serviceError(STORAGE_POLICY_CATALOG, error, "/admin/storage-policies"));
    }

    private Mono<ServerResponse> getStoragePolicy(ServerRequest request) {
        String id = request.pathVariable("id");
        return Mono.defer(() -> {
            StoragePolicyCatalog catalog = storagePolicyCatalog.getIfAvailable();
            if (catalog == null) {
                return notConfigured(STORAGE_POLICY_CATALOG, "/admin/storage-policies/" + id);
            }
            return catalog.findAll()
                .collectList()
                .flatMap(allPolicies -> catalog.findById(id)
                    .map(policy -> toPolicyMap(policy, id, allPolicies)))
                .flatMap(this::ok)
                .switchIfEmpty(notFound("storage-policy-not-found", "Storage policy not found: " + id,
                    "/admin/storage-policies/" + id,
                    Map.of("collection", link("/admin/storage-policies"))));
        }).onErrorResume(error -> serviceError(STORAGE_POLICY_CATALOG, error, "/admin/storage-policies/" + id));
    }

    private Mono<ServerResponse> validateStoragePolicy(ServerRequest request) {
        StoragePolicyCatalog catalog = storagePolicyCatalog.getIfAvailable();
        Mono<List<StoragePolicy>> allPoliciesMono = catalog == null
            ? Mono.just(List.of())
            : catalog.findAll().collectList().onErrorReturn(List.of());
        return request.bodyToMono(StoragePolicyCommand.class)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("Request body is required")))
            .flatMap(command -> allPoliciesMono.flatMap(allPolicies ->
                Mono.fromCallable(command::toDomain)
                    .map(policy -> validationResponse(true, toPolicyMap(policy, null, allPolicies), List.of()))
                    .onErrorResume(error -> Mono.just(validationResponse(false, null,
                        List.of(validationError("storagePolicy", error.getMessage())))))))
            .flatMap(this::ok)
            .onErrorResume(error -> badRequest("invalid-storage-policy-validation-request",
                error.getMessage(), "/admin/storage-policies/validate"));
    }

    private Mono<ServerResponse> readOnlyMutation(ServerRequest request) {
        return ServerResponse.status(HttpStatus.METHOD_NOT_ALLOWED)
            .header(HttpHeaders.ALLOW, "GET, HEAD")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(errorBody("admin-catalog-read-only",
                "Admin catalog endpoints are read-only. Change storage policies through configuration-as-code and redeploy/reload the catalog.",
                request.path(),
                Map.of(
                    "collection", link("/admin/storage-policies"),
                    "validate", link("/admin/storage-policies/validate", "POST"))));
    }

    private Mono<ServerResponse> listStorageDevices(ServerRequest request) {
        return Mono.defer(() -> {
            StorageDeviceCatalog catalog = storageDeviceCatalog.getIfAvailable();
            if (catalog == null) {
                return notConfigured(STORAGE_DEVICE_CATALOG, "/admin/storage-devices");
            }
            return catalog.findAll()
                .map(this::toDeviceMap)
                .collectList()
                .flatMap(items -> ok(collectionResponse("storageDevices", items,
                    Map.of(
                        "self", link("/admin/storage-devices"),
                        "admin", link("/admin/health")))));
        }).onErrorResume(error -> serviceError(STORAGE_DEVICE_CATALOG, error, "/admin/storage-devices"));
    }

    private Mono<ServerResponse> getStorageDevice(ServerRequest request) {
        String id = request.pathVariable("id");
        return Mono.defer(() -> {
            StorageDeviceCatalog catalog = storageDeviceCatalog.getIfAvailable();
            if (catalog == null) {
                return notConfigured(STORAGE_DEVICE_CATALOG, "/admin/storage-devices/" + id);
            }
            return catalog.findById(StorageDeviceId.of(id))
                .map(this::toDeviceMap)
                .flatMap(this::ok)
                .switchIfEmpty(notFound("storage-device-not-found", "Storage device not found: " + id,
                    "/admin/storage-devices/" + id,
                    Map.of("collection", link("/admin/storage-devices"))));
        }).onErrorResume(error -> serviceError(STORAGE_DEVICE_CATALOG, error, "/admin/storage-devices/" + id));
    }

    private Mono<ServerResponse> configureBucketQuota(ServerRequest request) {
        String bucket = request.pathVariable("bucket");
        BucketCapacityPort capacity = bucketCapacity == null ? null : bucketCapacity.getIfAvailable();
        if (capacity == null) {
            return notConfigured("bucket-capacity", request.path());
        }
        return request.bodyToMono(BucketQuotaCommand.class)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("Request body is required")))
            .flatMap(command -> capacity.configureQuota(bucket, command.quotaBytes()))
            .flatMap(state -> ok(toCapacityMap(state)))
            .onErrorResume(IllegalArgumentException.class,
                error -> badRequest("invalid-bucket-quota", error.getMessage(), request.path()));
    }

    private Mono<ServerResponse> getBucketCapacity(ServerRequest request) {
        String bucket = request.pathVariable("bucket");
        BucketCapacityPort capacity = bucketCapacity == null ? null : bucketCapacity.getIfAvailable();
        if (capacity == null) {
            return notConfigured("bucket-capacity", request.path());
        }
        return capacity.capacity(bucket).flatMap(state -> ok(toCapacityMap(state)));
    }

    private Map<String, Object> toCapacityMap(BucketCapacityPort.BucketCapacity state) {
        return Map.of(
            "bucket", state.bucket(),
            "usedBytes", state.usedBytes(),
            "reservedBytes", state.reservedBytes(),
            "quotaBytes", state.quotaBytes(),
            "rejectedReservations", state.rejectedReservations(),
            "lastRejectedBytes", state.lastRejectedBytes());
    }

    private Mono<ServerResponse> listDiskSets(ServerRequest request) {
        return Mono.defer(() -> {
            DiskSetCatalog catalog = diskSetCatalog.getIfAvailable();
            if (catalog == null) {
                return notConfigured(DISK_SET_CATALOG, "/admin/disk-sets");
            }
            return catalog.findAll()
                .map(this::toDiskSetMap)
                .collectList()
                .flatMap(items -> ok(collectionResponse("diskSets", items,
                    Map.of(
                        "self", link("/admin/disk-sets"),
                        "admin", link("/admin/health")))));
        }).onErrorResume(error -> serviceError(DISK_SET_CATALOG, error, "/admin/disk-sets"));
    }

    private Mono<ServerResponse> getDiskSet(ServerRequest request) {
        String id = request.pathVariable("id");
        return Mono.defer(() -> {
            DiskSetCatalog catalog = diskSetCatalog.getIfAvailable();
            if (catalog == null) {
                return notConfigured(DISK_SET_CATALOG, "/admin/disk-sets/" + id);
            }
            return catalog.findById(id)
                .map(this::toDiskSetMap)
                .flatMap(this::ok)
                .switchIfEmpty(notFound("disk-set-not-found", "Disk set not found: " + id,
                    "/admin/disk-sets/" + id,
                    Map.of("collection", link("/admin/disk-sets"))));
        }).onErrorResume(error -> serviceError(DISK_SET_CATALOG, error, "/admin/disk-sets/" + id));
    }

    private Mono<ServerResponse> ok(Object body) {
        return ServerResponse.ok()
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(body);
    }

    private Mono<ServerResponse> badRequest(String code, String message, String path) {
        return ServerResponse.badRequest()
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(errorBody(code, message, path, Map.of("admin", link("/admin/health"))));
    }

    private Mono<ServerResponse> notConfigured(String catalogName, String path) {
        return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(errorBody("catalog-not-configured",
                "Required catalog bean is not configured: " + catalogName,
                path,
                adminLinks()));
    }

    private Mono<ServerResponse> notFound(String code, String message, String path, Map<String, Object> links) {
        return ServerResponse.status(HttpStatus.NOT_FOUND)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(errorBody(code, message, path, links));
    }

    private Mono<ServerResponse> serviceError(String catalogName, Throwable error, String path) {
        return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(errorBody("catalog-unavailable",
                "Catalog is unavailable: " + catalogName,
                path,
                Map.of("message", safeMessage(error)),
                Map.of("admin", link("/admin/health"))));
    }

    private Map<String, Object> collectionResponse(
            String fieldName,
            List<Map<String, Object>> items,
            Map<String, Object> links) {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put(fieldName, items);
        response.put("count", items.size());
        response.put("_links", links);
        return response;
    }

    private Map<String, Object> validationResponse(
            boolean valid,
            Map<String, Object> policy,
            List<Map<String, Object>> errors) {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("valid", valid);
        response.put("errors", errors);
        if (policy != null) {
            response.put("policy", policy);
        }
        response.put("_links", Map.of(
            "self", link("/admin/storage-policies/validate", "POST"),
            "collection", link("/admin/storage-policies"),
            "admin", link("/admin/health")));
        return response;
    }

    private Map<String, Object> errorBody(
            String code,
            String message,
            String path,
            Map<String, Object> links) {
        return errorBody(code, message, path, Map.of(), links);
    }

    private Map<String, Object> errorBody(
            String code,
            String message,
            String path,
            Map<String, Object> details,
            Map<String, Object> links) {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("code", code);
        error.put("message", message == null ? "" : message);
        error.put("path", path);
        if (!details.isEmpty()) {
            error.put("details", details);
        }
        return Map.of(
            "error", error,
            "_links", links);
    }

    private Map<String, Object> validationError(String field, String message) {
        return Map.of(
            "field", field,
            "message", message == null ? "Validation failed" : message);
    }

    private Map<String, Object> adminLinks() {
        return Map.of(
            "self", link("/admin/health"),
            "live", link("/admin/live"),
            "ready", link("/admin/ready"),
            "backendStatus", link("/admin/backend-status"),
            "policies", link("/admin/storage-policies"),
            "devices", link("/admin/storage-devices"),
            "diskSets", link("/admin/disk-sets"),
            "validation", link("/admin/storage-policies/validate", "POST"),
            "s3KeyStatus", link("/admin/security/s3-keys"),
            "s3KeyRotate", link("/admin/security/s3-keys/rotate", "POST"));
    }

    private Map<String, Object> link(String href) {
        return Map.of("href", href);
    }

    private Map<String, Object> link(String href, String method) {
        return Map.of("href", href, "method", method);
    }

    private Map<String, Object> toPolicyMap(StoragePolicy policy, String catalogId, List<StoragePolicy> allPolicies) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("storageClassId", policy.id().value());
        map.put("parameterHash", policy.parameterHash());
        map.put("canonicalParameterDescriptor", policy.canonicalParameterDescriptor());
        List<String> interchangeable = allPolicies == null ? List.of() : allPolicies.stream()
            .filter(other -> !other.id().equals(policy.id()) && policy.isParameterInterchangeableWith(other))
            .map(other -> other.id().value())
            .distinct()
            .sorted()
            .toList();
        map.put("interchangeableStorageClasses", interchangeable);
        policy.dedup().ifPresent(dedup -> map.put("dedup", Map.of(
            "scope", dedup.scope().name(),
            "algorithm", dedup.algorithm().name(),
            "chunkSize", dedup.chunkSize(),
            "alignment", dedup.alignment().name())));
        policy.compression().ifPresent(compression -> map.put("compression", Map.of(
            "algorithm", compression.algorithm().name(),
            "level", compression.level())));
        policy.encryption().ifPresent(encryption -> {
            Map<String, Object> encryptionMap = new LinkedHashMap<>();
            encryptionMap.put("algorithm", encryption.algorithm().name());
            encryption.defaultKeyReference().ifPresent(key -> encryptionMap.put("defaultKeyReference", key.keyId()));
            map.put("encryption", encryptionMap);
        });
        policy.erasureCoding().ifPresent(erasureCoding -> map.put("erasureCoding", Map.of(
            "dataBlocks", erasureCoding.dataBlocks(),
            "parityBlocks", erasureCoding.parityBlocks())));
        map.put("replication", Map.of("factor", policy.replication().factor()));
        Map<String, Object> links = new LinkedHashMap<>();
        if (catalogId == null) {
            links.put("itemLookupTemplate", Map.of("href", "/admin/storage-policies/{id}", "templated", true));
        } else {
            links.put("self", link("/admin/storage-policies/" + catalogId));
        }
        links.put("collection", link("/admin/storage-policies"));
        links.put("validate", link("/admin/storage-policies/validate", "POST"));
        map.put("_links", links);
        return map;
    }

    private Map<String, Object> toDeviceMap(StorageDevice device) {
        return Map.of(
            "id", device.id().value(),
            "storagePath", device.storagePath(),
            "totalCapacityBytes", device.totalCapacityBytes(),
            "availableCapacityBytes", device.availableCapacityBytes(),
            "health", device.health().name(),
            "writeEligible", device.isWriteEligible(),
            "readEligible", device.isReadEligible(),
            "_links", Map.of(
                "self", link("/admin/storage-devices/" + device.id().value()),
                "collection", link("/admin/storage-devices")));
    }

    private Map<String, Object> toDiskSetMap(DiskSet diskSet) {
        return Map.of(
            "name", diskSet.name(),
            "failureDomain", diskSet.failureDomain().name(),
            "devices", diskSet.devices().stream().map(StorageDeviceId::value).toList(),
            "size", diskSet.size(),
            "_links", Map.of(
                "self", link("/admin/disk-sets/" + diskSet.name()),
                "collection", link("/admin/disk-sets")));
    }

    private static String safeMessage(Throwable error) {
        return error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage();
    }

    public record AdminRoute(String methods, String pathPattern, String purpose) { }

    record BucketQuotaCommand(long quotaBytes) { }

    record GrantPayload(String bucket, String keyPrefix, String permission) { }

    record CreateAccessKeyCommand(String principal, String accessKey, List<GrantPayload> grants) { }

    record UpdateGrantsCommand(List<GrantPayload> grants) { }

    record CreateUserCommand(String username, String password, List<GrantPayload> grants) { }

    record UpdatePasswordCommand(String password) { }

    record ConsoleLoginCommand(
            String username,
            String password,
            Boolean quickConnect,
            List<String> scopes,
            Integer ttlSeconds) {
        ConsoleLoginCommand(String username, String password, Boolean quickConnect) {
            this(username, password, quickConnect, null, null);
        }
    }

    record StoragePolicyCommand(
            String storageClassId,
            Map<String, Object> dedup,
            Map<String, Object> compression,
            Map<String, Object> encryption,
            Map<String, Object> erasureCoding,
            Map<String, Object> replication,
            Object replicationFactor) {

        StoragePolicy toDomain() {
            return StoragePolicy.of(
                StorageClassId.of(requiredText(storageClassId, "storageClassId")),
                dedup == null ? Optional.empty() : Optional.of(toDedupConfig(dedup)),
                compression == null ? Optional.empty() : Optional.of(toCompressionConfig(compression)),
                encryption == null ? Optional.empty() : Optional.of(toEncryptionPolicy(encryption)),
                erasureCoding == null ? Optional.empty() : Optional.of(toErasureCodingConfig(erasureCoding)),
                ReplicationConfig.of(resolveReplicationFactor()));
        }

        private DedupConfig toDedupConfig(Map<String, Object> value) {
            return DedupConfig.of(
                enumValue(DedupScope.class, value.get("scope"), "dedup.scope"),
                enumValue(FingerprintAlgorithm.class, value.get("algorithm"), "dedup.algorithm"),
                asLong(value.get("chunkSize"), "dedup.chunkSize", DedupConfig.DEFAULT_CHUNK_SIZE),
                value.containsKey("alignment")
                    ? enumValue(ChunkAlignment.class, value.get("alignment"), "dedup.alignment")
                    : ChunkAlignment.NONE);
        }

        private CompressionConfig toCompressionConfig(Map<String, Object> value) {
            return CompressionConfig.of(
                enumValue(CompressionAlgorithm.class, value.get("algorithm"), "compression.algorithm"),
                asInt(value.get("level"), "compression.level", 6));
        }

        private EncryptionPolicy toEncryptionPolicy(Map<String, Object> value) {
            Optional<KeyReference> defaultKeyReference = Optional.ofNullable(value.get("defaultKeyReference"))
                .or(() -> Optional.ofNullable(value.get("keyId")))
                .map(key -> KeyReference.of(requiredText(key, "encryption.defaultKeyReference")));
            return EncryptionPolicy.of(
                enumValue(EncryptionAlgorithm.class, value.get("algorithm"), "encryption.algorithm"),
                defaultKeyReference);
        }

        private ErasureCodingConfig toErasureCodingConfig(Map<String, Object> value) {
            return ErasureCodingConfig.of(
                asInt(value.get("dataBlocks"), "erasureCoding.dataBlocks"),
                asInt(value.get("parityBlocks"), "erasureCoding.parityBlocks"));
        }

        private int resolveReplicationFactor() {
            if (replicationFactor != null) {
                return asInt(replicationFactor, "replicationFactor");
            }
            if (replication != null && replication.containsKey("factor")) {
                return asInt(replication.get("factor"), "replication.factor");
            }
            return 1;
        }

        private static String requiredText(Object value, String field) {
            if (value == null) {
                throw new IllegalArgumentException(field + " is required");
            }
            String text = value.toString();
            if (text.isBlank()) {
                throw new IllegalArgumentException(field + " must not be blank");
            }
            return text;
        }

        private static <E extends Enum<E>> E enumValue(Class<E> type, Object value, String field) {
            String text = requiredText(value, field);
            try {
                return Enum.valueOf(type, text);
            } catch (IllegalArgumentException ex) {
                throw new IllegalArgumentException(field + " has unsupported value: " + text);
            }
        }

        private static int asInt(Object value, String field) {
            return asInt(value, field, null);
        }

        private static int asInt(Object value, String field, Integer defaultValue) {
            if (value == null) {
                if (defaultValue != null) {
                    return defaultValue;
                }
                throw new IllegalArgumentException(field + " is required");
            }
            long number = asLong(value, field, null);
            if (number < Integer.MIN_VALUE || number > Integer.MAX_VALUE) {
                throw new IllegalArgumentException(field + " is outside int range: " + number);
            }
            return (int) number;
        }

        private static long asLong(Object value, String field, Long defaultValue) {
            if (value == null) {
                if (defaultValue != null) {
                    return defaultValue;
                }
                throw new IllegalArgumentException(field + " is required");
            }
            if (value instanceof Number number) {
                double asDouble = number.doubleValue();
                long asLong = number.longValue();
                if (asDouble != (double) asLong) {
                    throw new IllegalArgumentException(field + " must be an integer number: " + value);
                }
                return asLong;
            }
            if (value instanceof String text && !text.isBlank()) {
                try {
                    return Long.parseLong(text);
                } catch (NumberFormatException ex) {
                    throw new IllegalArgumentException(field + " must be an integer number: " + text);
                }
            }
            throw new IllegalArgumentException(field + " must be an integer number");
        }
    }
}
