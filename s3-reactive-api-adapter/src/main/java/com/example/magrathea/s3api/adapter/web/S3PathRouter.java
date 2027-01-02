package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.s3api.dto.query.ErrorQuery;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.http.MediaType.APPLICATION_XML;
import static com.example.magrathea.s3api.security.S3RouteAuthorization.ResourceScope.BUCKET;
import static com.example.magrathea.s3api.security.S3RouteAuthorization.ResourceScope.OBJECT;
import static com.example.magrathea.s3api.security.S3RouteAuthorization.ResourceScope.SERVICE;
import static com.example.magrathea.s3api.security.S3RouteAuthorization.iam;
import static org.springframework.web.reactive.function.server.RequestPredicates.*;

/**
 * S3-compatible route composition.
 *
 * This class only declares HTTP route mappings. Endpoint behavior is delegated
 * to context-specific handlers so bucket and object concerns stay readable.
 */
public class S3PathRouter {

    private static final String OBJECT_PATH = "/{bucket}/{*key}";

    private final S3BucketOperationsHandler bucketOperations;
    private final S3BucketMetadataHandler bucketMetadata;
    private final S3ObjectOperationsHandler objectOperations;
    private final S3ObjectMetadataHandler objectMetadata;
    private final S3BucketConfigHandler bucketConfig;
    private final S3CorsHandler corsHandler;
    private final S3MultipartHandler multipartHandler;
    private final S3SessionHandler sessionHandler;
    private final S3WebsiteHandler websiteHandler;

    public S3PathRouter(S3BucketOperationsHandler bucketOperations,
                         S3BucketMetadataHandler bucketMetadata,
                         S3ObjectOperationsHandler objectOperations,
                         S3ObjectMetadataHandler objectMetadata,
                         S3BucketConfigHandler bucketConfig,
                         S3CorsHandler corsHandler,
                         S3MultipartHandler multipartHandler,
                         S3SessionHandler sessionHandler) {
        this(bucketOperations, bucketMetadata, objectOperations, objectMetadata,
            bucketConfig, corsHandler, multipartHandler, sessionHandler, null);
    }

    public S3PathRouter(S3BucketOperationsHandler bucketOperations,
                         S3BucketMetadataHandler bucketMetadata,
                         S3ObjectOperationsHandler objectOperations,
                         S3ObjectMetadataHandler objectMetadata,
                         S3BucketConfigHandler bucketConfig,
                         S3CorsHandler corsHandler,
                         S3MultipartHandler multipartHandler,
                         S3SessionHandler sessionHandler,
                         S3WebsiteHandler websiteHandler) {
        this.bucketOperations = bucketOperations;
        this.bucketMetadata = bucketMetadata;
        this.objectOperations = objectOperations;
        this.objectMetadata = objectMetadata;
        this.bucketConfig = bucketConfig;
        this.corsHandler = corsHandler;
        this.multipartHandler = multipartHandler;
        this.sessionHandler = sessionHandler;
        this.websiteHandler = websiteHandler;
    }

    public RouterFunction<ServerResponse> s3Routes() {
        RouterFunction<ServerResponse> coreRoutes = buildCoreRoutes();
        if (websiteHandler == null) {
            return coreRoutes;
        }
        RouterFunction<ServerResponse> websiteRoutes = RouterFunctions.route()
            .route(S3WebsiteHandler.isVirtualHostedWebsiteRequest(), websiteHandler::handleVirtualHosted)
            .GET("/_website/{bucket}", websiteHandler::handlePathHosted)
            .HEAD("/_website/{bucket}", websiteHandler::handlePathHosted)
            .GET("/_website/{bucket}/", websiteHandler::handlePathHosted)
            .HEAD("/_website/{bucket}/", websiteHandler::handlePathHosted)
            .GET("/_website/{bucket}/{*path}", websiteHandler::handlePathHosted)
            .HEAD("/_website/{bucket}/{*path}", websiteHandler::handlePathHosted)
            .build();
        return websiteRoutes.and(coreRoutes);
    }

    private RouterFunction<ServerResponse> buildCoreRoutes() {
        RouterFunctions.Builder builder = RouterFunctions
            .route()
            .route(S3CorsHandler::isPreflight, corsHandler::preflight)
            .GET("/", queryParam("directory-buckets", v -> true),
                iam("s3:ListAllMyBuckets", SERVICE, bucketOperations::listDirectoryBuckets))
            .GET("/", headers(h -> {
                    var host = h.firstHeader("Host");
                    return host != null && host.toLowerCase().startsWith("s3express");
                }),
                iam("s3:ListAllMyBuckets", SERVICE, bucketOperations::listDirectoryBuckets))
            .GET("/", accept(APPLICATION_XML),
                iam("s3:ListAllMyBuckets", SERVICE, bucketOperations::listBucketsXml))
            .GET("/", accept(APPLICATION_JSON),
                iam("s3:ListAllMyBuckets", SERVICE, bucketOperations::listBucketsJson))
            .GET("/", iam("s3:ListAllMyBuckets", SERVICE, bucketOperations::listBucketsXml))
            .POST("/", S3PathRouter::rootPostMethodNotAllowed)
            .GET("/v20180820/configuration/publicAccessBlock",
                iam("s3:GetAccountPublicAccessBlock", SERVICE, bucketConfig::getAccountPublicAccessBlock))
            .PUT("/v20180820/configuration/publicAccessBlock",
                iam("s3:PutAccountPublicAccessBlock", SERVICE, bucketConfig::putAccountPublicAccessBlock))
            .DELETE("/v20180820/configuration/publicAccessBlock",
                iam("s3:DeleteAccountPublicAccessBlock", SERVICE, bucketConfig::deleteAccountPublicAccessBlock))
            .POST("/WriteGetObjectResponse", objectOperations::writeGetObjectResponse);

        // Support both "/{bucket}" (AWS SDKs) and "/{bucket}/" (minio-go, warp, mc, rclone, restic)
        registerBucketRoutes(builder, "/{bucket}");
        registerBucketRoutes(builder, "/{bucket}/");

        return builder
            .route(path("/{bucket}/.magrathea-internal/{*key}"),
                S3PathRouter::internalObjectNotFound)
            .POST(OBJECT_PATH, queryParam("uploads", v -> true),
                iam("s3:PutObject", OBJECT, multipartHandler::initiateMultipartUpload))
            .POST(OBJECT_PATH, queryParam("uploadId", v -> true),
                iam("s3:PutObject", OBJECT, multipartHandler::completeMultipartUpload))
            .GET(OBJECT_PATH, queryParam("acl", v -> true),
                iam("s3:GetObjectAcl", OBJECT, objectMetadata::getObjectAcl))
            .GET(OBJECT_PATH, queryParam("tagging", v -> true),
                iam("s3:GetObjectTagging", OBJECT, objectMetadata::getObjectTagging))
            .GET(OBJECT_PATH, queryParam("attributes", v -> true),
                iam("s3:GetObjectAttributes", OBJECT, objectMetadata::getObjectAttributes))
            .GET(OBJECT_PATH, queryParam("encryption", v -> true), objectMetadata::getObjectEncryption)
            .GET(OBJECT_PATH, queryParam("restore", v -> true), objectMetadata::getObjectRestore)
            .GET(OBJECT_PATH, queryParam("legal-hold", v -> true),
                iam("s3:GetObjectLegalHold", OBJECT, objectMetadata::getObjectLegalHold))
            .GET(OBJECT_PATH, queryParam("object-lock", v -> true),
                iam("s3:GetObjectRetention", OBJECT, objectMetadata::getObjectLockConfiguration))
            .GET(OBJECT_PATH, queryParam("retention", v -> true),
                iam("s3:GetObjectRetention", OBJECT, objectMetadata::getObjectRetention))
            .GET(OBJECT_PATH, queryParam("uploadId", v -> true),
                iam("s3:ListMultipartUploadParts", OBJECT, multipartHandler::listParts))
            .PUT(OBJECT_PATH, queryParam("acl", v -> true),
                iam("s3:PutObjectAcl", OBJECT, objectMetadata::putObjectAcl))
            .PUT(OBJECT_PATH, queryParam("tagging", v -> true),
                iam("s3:PutObjectTagging", OBJECT, objectMetadata::putObjectTagging))
            .PUT(OBJECT_PATH, queryParam("legal-hold", v -> true),
                iam("s3:PutObjectLegalHold", OBJECT, objectMetadata::putObjectLegalHold))
            .PUT(OBJECT_PATH, queryParam("retention", v -> true),
                iam("s3:PutObjectRetention", OBJECT, objectMetadata::putObjectRetention))
            .PUT(OBJECT_PATH, queryParam("lock", v -> true),
                iam("s3:PutObject", OBJECT, S3PathRouter::unsupportedObjectLevelSubresource))
            .PUT(OBJECT_PATH, queryParam("archive", v -> true),
                iam("s3:PutObject", OBJECT, S3PathRouter::unsupportedObjectLevelSubresource))
            .PUT(OBJECT_PATH, queryParam("uploadId", v -> true).and(headers(h -> h.firstHeader("x-amz-copy-source") != null)),
                iam("s3:PutObject", OBJECT, multipartHandler::uploadPartCopy))
            .PUT(OBJECT_PATH, queryParam("uploadId", v -> true),
                iam("s3:PutObject", OBJECT, multipartHandler::uploadPart))
            .PUT(OBJECT_PATH, request -> request.headers().firstHeader("x-amz-copy-source") != null,
                iam("s3:PutObject", OBJECT, objectOperations::copyObject))
            .PUT(OBJECT_PATH, queryParam("rename", v -> true), objectOperations::renameObject)
            .PUT(OBJECT_PATH, queryParam("encryption", v -> true), objectMetadata::updateObjectEncryption)
            .PUT(OBJECT_PATH, request -> "WriteGetObjectResponse".equals(request.queryParam("x-id").orElse("")), objectOperations::writeGetObjectResponse)
            .PUT(OBJECT_PATH, iam("s3:PutObject", OBJECT, objectOperations::putObject))
            .GET(OBJECT_PATH, queryParam("torrent", v -> true), objectOperations::getObjectTorrent)
            .GET(OBJECT_PATH, iam("s3:GetObject", OBJECT, objectOperations::getObject))
            .HEAD(OBJECT_PATH, iam("s3:GetObject", OBJECT, objectOperations::headObject))
            .DELETE(OBJECT_PATH, queryParam("tagging", v -> true),
                iam("s3:DeleteObjectTagging", OBJECT, objectMetadata::deleteObjectTagging))
            .DELETE(OBJECT_PATH, queryParam("uploadId", v -> true),
                iam("s3:AbortMultipartUpload", OBJECT, multipartHandler::abortMultipartUpload))
            .DELETE(OBJECT_PATH, iam("s3:DeleteObject", OBJECT, objectOperations::deleteObject))
            .POST(OBJECT_PATH, queryParam("restore", v -> true), objectOperations::restoreObject)
            .POST(OBJECT_PATH, queryParam("select", v -> true), objectOperations::selectObjectContent)
            .build();
    }

    private void registerBucketRoutes(RouterFunctions.Builder builder, String bp) {
        builder
            .GET(bp, queryParam("acl", v -> true),
                iam("s3:GetBucketAcl", BUCKET, bucketMetadata::getBucketAcl))
            .GET(bp, queryParam("tagging", v -> true),
                iam("s3:GetBucketTagging", BUCKET, bucketMetadata::getBucketTagging))
            .GET(bp, queryParam("location", v -> true),
                iam("s3:GetBucketLocation", BUCKET, bucketOperations::getBucketLocation))
            .GET(bp, queryParam("versioning", v -> true),
                iam("s3:GetBucketVersioning", BUCKET, bucketOperations::getBucketVersioning))
            .GET(bp, queryParam("versions", v -> true),
                iam("s3:ListBucketVersions", BUCKET, bucketOperations::listObjectVersions))
            .GET(bp, queryParam("list-type", "2"),
                iam("s3:ListBucket", BUCKET, bucketOperations::listObjectsV2Xml))
            .GET(bp, queryParam("search", v -> true),
                iam("s3:ListBucket", BUCKET, bucketOperations::searchObjectsMetadata))
            .GET(bp, queryParam("cors", v -> true),
                iam("s3:GetBucketCORS", BUCKET, bucketConfig::getBucketCors))
            .GET(bp, queryParam("lifecycle", v -> true), bucketConfig::getBucketLifecycle)
            .GET(bp, queryParam("policyStatus", v -> true),
                iam("s3:GetBucketPolicyStatus", BUCKET, bucketConfig::getBucketPolicyStatus))
            .GET(bp, queryParam("policy", v -> true),
                iam("s3:GetBucketPolicy", BUCKET, bucketConfig::getBucketPolicy))
            .GET(bp, queryParam("encryption", v -> true), bucketConfig::getBucketEncryption)
            .GET(bp, queryParam("logging", v -> true), bucketConfig::getBucketLogging)
            .GET(bp, queryParam("website", v -> true), bucketConfig::getBucketWebsite)
            .GET(bp, queryParam("notification", v -> true),
                iam("s3:GetBucketNotification", BUCKET, bucketConfig::getBucketNotification))
            .GET(bp, queryParam("replication", v -> true), bucketConfig::getBucketReplication)
            .GET(bp, queryParam("requestPayment", v -> true), bucketConfig::getBucketRequestPayment)
            .GET(bp, queryParam("ownershipControls", v -> true),
                iam("s3:GetBucketOwnershipControls", BUCKET, bucketConfig::getBucketOwnershipControls))
            .GET(bp, queryParam("publicAccessBlock", v -> true),
                iam("s3:GetBucketPublicAccessBlock", BUCKET, bucketConfig::getPublicAccessBlock))
            .GET(bp, queryParam("accelerate", v -> true), bucketConfig::getBucketAccelerate)
            .GET(bp, queryParam("session", v -> true),
                iam("s3:CreateSession", BUCKET, sessionHandler::createSession))
            .GET(bp, queryParam("analytics", v -> true)
                .and(queryParam("id", v -> true).or(queryParam("analyticsId", v -> true)))
                .and(queryParam("list-type", v -> true).negate()), bucketConfig::getBucketAnalytics)
            .GET(bp, queryParam("analytics", v -> true), bucketConfig::listBucketAnalyticsConfigurations)
            .GET(bp, queryParam("inventory", v -> true)
                .and(queryParam("id", v -> true).or(queryParam("inventoryId", v -> true)))
                .and(queryParam("list-type", v -> true).negate()),
                iam("s3:GetInventoryConfiguration", BUCKET, bucketConfig::getBucketInventory))
            .GET(bp, queryParam("inventory", v -> true),
                iam("s3:GetInventoryConfiguration", BUCKET, bucketConfig::listBucketInventoryConfigurations))
            .GET(bp, queryParam("metrics", v -> true)
                .and(queryParam("id", v -> true))
                .and(queryParam("list-type", v -> true).negate()), bucketConfig::getBucketMetrics)
            .GET(bp, queryParam("metrics", v -> true), bucketConfig::listBucketMetricsConfigurations)
            .GET(bp, queryParam("intelligent-tiering", v -> true)
                .and(queryParam("id", v -> true))
                .and(queryParam("list-type", v -> true).negate()), bucketConfig::getBucketIntelligentTiering)
            .GET(bp, queryParam("intelligent-tiering", v -> true), bucketConfig::listBucketIntelligentTieringConfigurations)
            .GET(bp, queryParam("uploads", v -> true),
                iam("s3:ListBucketMultipartUploads", BUCKET, multipartHandler::listMultipartUploads))
            .GET(bp, queryParam("object-lock", v -> true),
                iam("s3:GetBucketObjectLockConfiguration", BUCKET, bucketConfig::getObjectLockConfiguration))
            .PUT(bp, queryParam("object-lock", v -> true),
                iam("s3:PutBucketObjectLockConfiguration", BUCKET, bucketConfig::putObjectLockConfiguration))
            .GET(bp, queryParam("abac", v -> true),
                iam("s3:GetBucketAbac", BUCKET, bucketConfig::getBucketAbac))
            .PUT(bp, queryParam("abac", v -> true),
                iam("s3:PutBucketAbac", BUCKET, bucketConfig::putBucketAbac))
            .GET(bp, queryParam("metadataConfiguration", v -> true).or(queryParam("metadata-config", v -> true)),
                iam("s3:GetBucketMetadataTableConfiguration", BUCKET, bucketConfig::getBucketMetadataConfiguration))
            .POST(bp, queryParam("metadataConfiguration", v -> true),
                iam("s3:CreateBucketMetadataTableConfiguration", BUCKET, bucketConfig::putBucketMetadataConfiguration))
            .PUT(bp, queryParam("metadataConfiguration", v -> true).or(queryParam("metadata-config", v -> true)),
                iam("s3:CreateBucketMetadataTableConfiguration", BUCKET, bucketConfig::putBucketMetadataConfiguration))
            .DELETE(bp, queryParam("metadataConfiguration", v -> true).or(queryParam("metadata-config", v -> true)),
                iam("s3:DeleteBucketMetadataTableConfiguration", BUCKET, bucketConfig::deleteBucketMetadataConfiguration))
            .GET(bp, queryParam("metadataTable", v -> true).or(queryParam("metadata-table-config", v -> true)),
                iam("s3:GetBucketMetadataTableConfiguration", BUCKET, bucketConfig::getBucketMetadataTableConfiguration))
            .POST(bp, queryParam("metadataTable", v -> true),
                iam("s3:CreateBucketMetadataTableConfiguration", BUCKET, bucketConfig::putBucketMetadataTableConfiguration))
            .PUT(bp, queryParam("metadataTable", v -> true).or(queryParam("metadata-table-config", v -> true)),
                iam("s3:CreateBucketMetadataTableConfiguration", BUCKET, bucketConfig::putBucketMetadataTableConfiguration))
            .DELETE(bp, queryParam("metadataTable", v -> true).or(queryParam("metadata-table-config", v -> true)),
                iam("s3:DeleteBucketMetadataTableConfiguration", BUCKET, bucketConfig::deleteBucketMetadataTableConfiguration))
            .GET(bp, queryParam("metadataInventoryTable", v -> true).or(queryParam("inventory-table-config", v -> true)),
                iam("s3:GetBucketMetadataTableConfiguration", BUCKET, bucketConfig::getBucketInventoryTableConfiguration))
            .PUT(bp, queryParam("metadataInventoryTable", v -> true).or(queryParam("inventory-table-config", v -> true)),
                iam("s3:UpdateBucketMetadataInventoryTableConfiguration", BUCKET, bucketConfig::putBucketInventoryTableConfiguration))
            .GET(bp, queryParam("metadataJournalTable", v -> true).or(queryParam("journal-table-config", v -> true)),
                iam("s3:GetBucketMetadataTableConfiguration", BUCKET, bucketConfig::getBucketJournalTableConfiguration))
            .PUT(bp, queryParam("metadataJournalTable", v -> true).or(queryParam("journal-table-config", v -> true)),
                iam("s3:UpdateBucketMetadataJournalTableConfiguration", BUCKET, bucketConfig::putBucketJournalTableConfiguration))
            .GET(bp, accept(APPLICATION_XML),
                iam("s3:ListBucket", BUCKET, bucketOperations::listObjectsXml))
            .PUT(bp, queryParam("acl", v -> true),
                iam("s3:PutBucketAcl", BUCKET, bucketMetadata::putBucketAcl))
            .PUT(bp, queryParam("tagging", v -> true),
                iam("s3:PutBucketTagging", BUCKET, bucketMetadata::putBucketTagging))
            .PUT(bp, queryParam("versioning", v -> true),
                iam("s3:PutBucketVersioning", BUCKET, bucketOperations::putBucketVersioning))
            .PUT(bp, queryParam("cors", v -> true),
                iam("s3:PutBucketCORS", BUCKET, bucketConfig::putBucketCors))
            .PUT(bp, queryParam("lifecycle", v -> true), bucketConfig::putBucketLifecycle)
            .PUT(bp, queryParam("policy", v -> true),
                iam("s3:PutBucketPolicy", BUCKET, bucketConfig::putBucketPolicy))
            .PUT(bp, queryParam("encryption", v -> true), bucketConfig::putBucketEncryption)
            .PUT(bp, queryParam("logging", v -> true), bucketConfig::putBucketLogging)
            .PUT(bp, queryParam("website", v -> true), bucketConfig::putBucketWebsite)
            .PUT(bp, queryParam("notification", v -> true),
                iam("s3:PutBucketNotification", BUCKET, bucketConfig::putBucketNotification))
            .PUT(bp, queryParam("replication", v -> true), bucketConfig::putBucketReplication)
            .PUT(bp, queryParam("requestPayment", v -> true), bucketConfig::putBucketRequestPayment)
            .PUT(bp, queryParam("ownershipControls", v -> true),
                iam("s3:PutBucketOwnershipControls", BUCKET, bucketConfig::putBucketOwnershipControls))
            .PUT(bp, queryParam("publicAccessBlock", v -> true),
                iam("s3:PutBucketPublicAccessBlock", BUCKET, bucketConfig::putPublicAccessBlock))
            .PUT(bp, queryParam("accelerate", v -> true), bucketConfig::putBucketAccelerate)
            .PUT(bp, queryParam("analytics", v -> true), bucketConfig::putBucketAnalytics)
            .PUT(bp, queryParam("inventory", v -> true),
                iam("s3:PutInventoryConfiguration", BUCKET, bucketConfig::putBucketInventory))
            .PUT(bp, queryParam("metrics", v -> true), bucketConfig::putBucketMetrics)
            .PUT(bp, queryParam("intelligent-tiering", v -> true), bucketConfig::putBucketIntelligentTiering)
            .PUT(bp, iam("s3:CreateBucket", BUCKET, bucketOperations::createBucket))
            .HEAD(bp, iam("s3:ListBucket", BUCKET, bucketOperations::headBucket))
            .DELETE(bp, queryParam("tagging", v -> true),
                iam("s3:PutBucketTagging", BUCKET, bucketMetadata::deleteBucketTagging))
            .DELETE(bp, queryParam("cors", v -> true),
                iam("s3:PutBucketCORS", BUCKET, bucketConfig::deleteBucketCors))
            .DELETE(bp, queryParam("lifecycle", v -> true), bucketConfig::deleteBucketLifecycle)
            .DELETE(bp, queryParam("policy", v -> true),
                iam("s3:DeleteBucketPolicy", BUCKET, bucketConfig::deleteBucketPolicy))
            .DELETE(bp, queryParam("encryption", v -> true), bucketConfig::deleteBucketEncryption)
            .DELETE(bp, queryParam("logging", v -> true), bucketConfig::deleteBucketLogging)
            .DELETE(bp, queryParam("website", v -> true), bucketConfig::deleteBucketWebsite)
            .DELETE(bp, queryParam("notification", v -> true),
                iam("s3:PutBucketNotification", BUCKET, bucketConfig::deleteBucketNotification))
            .DELETE(bp, queryParam("replication", v -> true), bucketConfig::deleteBucketReplication)
            .DELETE(bp, queryParam("requestPayment", v -> true), bucketConfig::deleteBucketRequestPayment)
            .DELETE(bp, queryParam("ownershipControls", v -> true),
                iam("s3:PutBucketOwnershipControls", BUCKET, bucketConfig::deleteBucketOwnershipControls))
            .DELETE(bp, queryParam("publicAccessBlock", v -> true),
                iam("s3:PutBucketPublicAccessBlock", BUCKET, bucketConfig::deletePublicAccessBlock))
            .DELETE(bp, queryParam("accelerate", v -> true), bucketConfig::deleteBucketAccelerate)
            .DELETE(bp, queryParam("analytics", v -> true), bucketConfig::deleteBucketAnalytics)
            .DELETE(bp, queryParam("inventory", v -> true),
                iam("s3:PutInventoryConfiguration", BUCKET, bucketConfig::deleteBucketInventory))
            .DELETE(bp, queryParam("metrics", v -> true), bucketConfig::deleteBucketMetrics)
            .DELETE(bp, queryParam("intelligent-tiering", v -> true), bucketConfig::deleteBucketIntelligentTiering)
            .DELETE(bp, iam("s3:DeleteBucket", BUCKET, bucketOperations::deleteBucket))
            .POST(bp, queryParam("delete", v -> true),
                iam("s3:DeleteObject", BUCKET, objectOperations::deleteObjects))
            .POST(bp, queryParam("session", v -> true), sessionHandler::createSession)
            .POST(bp, headers(h -> {
                String ct = h.firstHeader("Content-Type");
                return ct != null && ct.toLowerCase(java.util.Locale.ROOT).startsWith("multipart/form-data");
            }), objectOperations::postObject)
            .route(path(bp), S3PathRouter::bucketRequestNotFound);
    }

    private static reactor.core.publisher.Mono<ServerResponse> rootPostMethodNotAllowed(
            org.springframework.web.reactive.function.server.ServerRequest request) {
        return ServerResponse.status(HttpStatus.METHOD_NOT_ALLOWED)
            .header("Allow", "GET")
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(ErrorQuery.from("MethodNotAllowed", "The specified method is not allowed against this resource."));
    }

    private static reactor.core.publisher.Mono<ServerResponse> unsupportedObjectLevelSubresource(
            org.springframework.web.reactive.function.server.ServerRequest request) {
        return ServerResponse.status(HttpStatus.NOT_IMPLEMENTED)
            .contentType(APPLICATION_XML)
            .bodyValue(ErrorQuery.from("NotImplemented", "The requested object subresource is not supported"));
    }

    private static reactor.core.publisher.Mono<ServerResponse> bucketRequestNotFound(
            org.springframework.web.reactive.function.server.ServerRequest request) {
        return ServerResponse.status(HttpStatus.NOT_FOUND)
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found"));
    }

    private static reactor.core.publisher.Mono<ServerResponse> internalObjectNotFound(
            org.springframework.web.reactive.function.server.ServerRequest request) {
        return ServerResponse.status(HttpStatus.NOT_FOUND)
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(ErrorQuery.from("NoSuchKey", "Object not found"));
    }
}
