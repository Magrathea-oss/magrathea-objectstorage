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
        RouterFunction<ServerResponse> coreRoutes = RouterFunctions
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
            .POST("/WriteGetObjectResponse", objectOperations::writeGetObjectResponse)

            .GET("/{bucket}", queryParam("acl",v -> true), bucketMetadata::getBucketAcl)
            .GET("/{bucket}", queryParam("tagging", v -> true),
                iam("s3:GetBucketTagging", BUCKET, bucketMetadata::getBucketTagging))
            .GET("/{bucket}", queryParam("location", v -> true),
                iam("s3:GetBucketLocation", BUCKET, bucketOperations::getBucketLocation))
            .GET("/{bucket}", queryParam("versioning", v -> true),
                iam("s3:GetBucketVersioning", BUCKET, bucketOperations::getBucketVersioning))
            .GET("/{bucket}", queryParam("versions", v -> true),
                iam("s3:ListBucketVersions", BUCKET, bucketOperations::listObjectVersions))
            .GET("/{bucket}", queryParam("list-type","2"),
                iam("s3:ListBucket", BUCKET, bucketOperations::listObjectsV2Xml))
            .GET("/{bucket}", queryParam("cors", v -> true),
                iam("s3:GetBucketCORS", BUCKET, bucketConfig::getBucketCors))
            .GET("/{bucket}", queryParam("lifecycle", v -> true), bucketConfig::getBucketLifecycle)
            .GET("/{bucket}", queryParam("policyStatus", v -> true),
                iam("s3:GetBucketPolicyStatus", BUCKET, bucketConfig::getBucketPolicyStatus))
            .GET("/{bucket}", queryParam("policy", v -> true),
                iam("s3:GetBucketPolicy", BUCKET, bucketConfig::getBucketPolicy))
            .GET("/{bucket}", queryParam("encryption", v -> true), bucketConfig::getBucketEncryption)
            .GET("/{bucket}", queryParam("logging", v -> true), bucketConfig::getBucketLogging)
            .GET("/{bucket}", queryParam("website", v -> true), bucketConfig::getBucketWebsite)
            .GET("/{bucket}", queryParam("notification", v -> true), bucketConfig::getBucketNotification)
            .GET("/{bucket}", queryParam("replication", v -> true), bucketConfig::getBucketReplication)
            .GET("/{bucket}", queryParam("requestPayment", v -> true), bucketConfig::getBucketRequestPayment)
            .GET("/{bucket}", queryParam("ownershipControls", v -> true), bucketConfig::getBucketOwnershipControls)
            .GET("/{bucket}", queryParam("publicAccessBlock", v -> true), bucketConfig::getPublicAccessBlock)
            .GET("/{bucket}", queryParam("accelerate", v -> true), bucketConfig::getBucketAccelerate)
            .GET("/{bucket}", queryParam("session", v -> true),
                iam("s3:CreateSession", BUCKET, sessionHandler::createSession))
            .GET("/{bucket}", queryParam("analytics", v -> true)
                .and(queryParam("id", v -> true).or(queryParam("analyticsId", v -> true)))
                .and(queryParam("list-type", v -> true).negate()), bucketConfig::getBucketAnalytics)
            .GET("/{bucket}", queryParam("analytics", v -> true), bucketConfig::listBucketAnalyticsConfigurations)
            .GET("/{bucket}", queryParam("inventory", v -> true)
                .and(queryParam("id", v -> true).or(queryParam("inventoryId", v -> true)))
                .and(queryParam("list-type", v -> true).negate()), bucketConfig::getBucketInventory)
            .GET("/{bucket}", queryParam("inventory", v -> true), bucketConfig::listBucketInventoryConfigurations)
            .GET("/{bucket}", queryParam("metrics", v -> true)
                .and(queryParam("id", v -> true))
                .and(queryParam("list-type", v -> true).negate()), bucketConfig::getBucketMetrics)
            .GET("/{bucket}", queryParam("metrics", v -> true), bucketConfig::listBucketMetricsConfigurations)
            .GET("/{bucket}", queryParam("intelligent-tiering", v -> true)
                .and(queryParam("id", v -> true))
                .and(queryParam("list-type", v -> true).negate()), bucketConfig::getBucketIntelligentTiering)
            .GET("/{bucket}", queryParam("intelligent-tiering", v -> true), bucketConfig::listBucketIntelligentTieringConfigurations)
            .GET("/{bucket}", queryParam("uploads", v -> true),
                iam("s3:ListBucketMultipartUploads", BUCKET, multipartHandler::listMultipartUploads))
            .GET("/{bucket}", queryParam("object-lock", v -> true), bucketConfig::getObjectLockConfiguration)
            .PUT("/{bucket}", queryParam("object-lock", v -> true), bucketConfig::putObjectLockConfiguration)
            .GET("/{bucket}", queryParam("abac", v -> true), bucketConfig::getBucketAbac)
            .PUT("/{bucket}", queryParam("abac", v -> true), bucketConfig::putBucketAbac)
            .GET("/{bucket}", queryParam("metadataConfiguration", v -> true).or(queryParam("metadata-config", v -> true)),
                bucketConfig::getBucketMetadataConfiguration)
            .POST("/{bucket}", queryParam("metadataConfiguration", v -> true), bucketConfig::putBucketMetadataConfiguration)
            .PUT("/{bucket}", queryParam("metadataConfiguration", v -> true).or(queryParam("metadata-config", v -> true)),
                bucketConfig::putBucketMetadataConfiguration)
            .DELETE("/{bucket}", queryParam("metadataConfiguration", v -> true).or(queryParam("metadata-config", v -> true)),
                bucketConfig::deleteBucketMetadataConfiguration)
            .GET("/{bucket}", queryParam("metadataTable", v -> true).or(queryParam("metadata-table-config", v -> true)),
                bucketConfig::getBucketMetadataTableConfiguration)
            .POST("/{bucket}", queryParam("metadataTable", v -> true), bucketConfig::putBucketMetadataTableConfiguration)
            .PUT("/{bucket}", queryParam("metadataTable", v -> true).or(queryParam("metadata-table-config", v -> true)),
                bucketConfig::putBucketMetadataTableConfiguration)
            .DELETE("/{bucket}", queryParam("metadataTable", v -> true).or(queryParam("metadata-table-config", v -> true)),
                bucketConfig::deleteBucketMetadataTableConfiguration)
            .GET("/{bucket}", queryParam("metadataInventoryTable", v -> true).or(queryParam("inventory-table-config", v -> true)),
                bucketConfig::getBucketInventoryTableConfiguration)
            .PUT("/{bucket}", queryParam("metadataInventoryTable", v -> true).or(queryParam("inventory-table-config", v -> true)),
                bucketConfig::putBucketInventoryTableConfiguration)
            .GET("/{bucket}", queryParam("metadataJournalTable", v -> true).or(queryParam("journal-table-config", v -> true)),
                bucketConfig::getBucketJournalTableConfiguration)
            .PUT("/{bucket}", queryParam("metadataJournalTable", v -> true).or(queryParam("journal-table-config", v -> true)),
                bucketConfig::putBucketJournalTableConfiguration)
            .GET("/{bucket}", accept(APPLICATION_XML),
                iam("s3:ListBucket", BUCKET, bucketOperations::listObjectsXml))
            .PUT("/{bucket}", queryParam("acl", v -> true), bucketMetadata::putBucketAcl)
            .PUT("/{bucket}", queryParam("tagging", v -> true),
                iam("s3:PutBucketTagging", BUCKET, bucketMetadata::putBucketTagging))
            .PUT("/{bucket}", queryParam("versioning", v -> true),
                iam("s3:PutBucketVersioning", BUCKET, bucketOperations::putBucketVersioning))
            .PUT("/{bucket}", queryParam("cors", v -> true),
                iam("s3:PutBucketCORS", BUCKET, bucketConfig::putBucketCors))
            .PUT("/{bucket}", queryParam("lifecycle", v -> true), bucketConfig::putBucketLifecycle)
            .PUT("/{bucket}", queryParam("policy", v -> true),
                iam("s3:PutBucketPolicy", BUCKET, bucketConfig::putBucketPolicy))
            .PUT("/{bucket}", queryParam("encryption", v -> true), bucketConfig::putBucketEncryption)
            .PUT("/{bucket}", queryParam("logging", v -> true), bucketConfig::putBucketLogging)
            .PUT("/{bucket}", queryParam("website", v -> true), bucketConfig::putBucketWebsite)
            .PUT("/{bucket}", queryParam("notification", v -> true), bucketConfig::putBucketNotification)
            .PUT("/{bucket}", queryParam("replication", v -> true), bucketConfig::putBucketReplication)
            .PUT("/{bucket}", queryParam("requestPayment", v -> true), bucketConfig::putBucketRequestPayment)
            .PUT("/{bucket}", queryParam("ownershipControls", v -> true), bucketConfig::putBucketOwnershipControls)
            .PUT("/{bucket}", queryParam("publicAccessBlock", v -> true), bucketConfig::putPublicAccessBlock)
            .PUT("/{bucket}", queryParam("accelerate", v -> true), bucketConfig::putBucketAccelerate)
            .PUT("/{bucket}", queryParam("analytics", v -> true), bucketConfig::putBucketAnalytics)
            .PUT("/{bucket}", queryParam("inventory", v -> true), bucketConfig::putBucketInventory)
            .PUT("/{bucket}", queryParam("metrics", v -> true), bucketConfig::putBucketMetrics)
            .PUT("/{bucket}", queryParam("intelligent-tiering", v -> true), bucketConfig::putBucketIntelligentTiering)
            .PUT("/{bucket}", iam("s3:CreateBucket", BUCKET, bucketOperations::createBucket))
            .HEAD("/{bucket}", iam("s3:ListBucket", BUCKET, bucketOperations::headBucket))
            // S3 uses the PutBucketTagging permission for DeleteBucketTagging too.
            .DELETE("/{bucket}", queryParam("tagging", v -> true),
                iam("s3:PutBucketTagging", BUCKET, bucketMetadata::deleteBucketTagging))
            // S3 uses the PutBucketCORS permission for DeleteBucketCors too.
            .DELETE("/{bucket}", queryParam("cors", v -> true),
                iam("s3:PutBucketCORS", BUCKET, bucketConfig::deleteBucketCors))
            .DELETE("/{bucket}", queryParam("lifecycle", v -> true), bucketConfig::deleteBucketLifecycle)
            .DELETE("/{bucket}", queryParam("policy", v -> true),
                iam("s3:DeleteBucketPolicy", BUCKET, bucketConfig::deleteBucketPolicy))
            .DELETE("/{bucket}", queryParam("encryption", v -> true), bucketConfig::deleteBucketEncryption)
            .DELETE("/{bucket}", queryParam("logging", v -> true), bucketConfig::deleteBucketLogging)
            .DELETE("/{bucket}", queryParam("website", v -> true), bucketConfig::deleteBucketWebsite)
            .DELETE("/{bucket}", queryParam("notification", v -> true), bucketConfig::deleteBucketNotification)
            .DELETE("/{bucket}", queryParam("replication", v -> true), bucketConfig::deleteBucketReplication)
            .DELETE("/{bucket}", queryParam("requestPayment", v -> true), bucketConfig::deleteBucketRequestPayment)
            .DELETE("/{bucket}", queryParam("ownershipControls", v -> true), bucketConfig::deleteBucketOwnershipControls)
            .DELETE("/{bucket}", queryParam("publicAccessBlock", v -> true), bucketConfig::deletePublicAccessBlock)
            .DELETE("/{bucket}", queryParam("accelerate", v -> true), bucketConfig::deleteBucketAccelerate)
            .DELETE("/{bucket}", queryParam("analytics", v -> true), bucketConfig::deleteBucketAnalytics)
            .DELETE("/{bucket}", queryParam("inventory", v -> true), bucketConfig::deleteBucketInventory)
            .DELETE("/{bucket}", queryParam("metrics", v -> true), bucketConfig::deleteBucketMetrics)
            .DELETE("/{bucket}", queryParam("intelligent-tiering", v -> true), bucketConfig::deleteBucketIntelligentTiering)
            .DELETE("/{bucket}", iam("s3:DeleteBucket", BUCKET, bucketOperations::deleteBucket))

            .route(path("/{bucket}/.magrathea-internal/{*key}"),
                S3PathRouter::internalObjectNotFound)
            .POST("/{bucket}", queryParam("delete", v -> true), objectOperations::deleteObjects)
            .POST("/{bucket}", queryParam("session", v -> true), sessionHandler::createSession)
            .route(path("/{bucket}"), S3PathRouter::bucketRequestNotFound)
            .POST(OBJECT_PATH, queryParam("uploads", v -> true),
                iam("s3:PutObject", OBJECT, multipartHandler::initiateMultipartUpload))
            .POST(OBJECT_PATH, queryParam("uploadId", v -> true),
                iam("s3:PutObject", OBJECT, multipartHandler::completeMultipartUpload))
            .GET(OBJECT_PATH, queryParam("acl", v -> true), objectMetadata::getObjectAcl)
            .GET(OBJECT_PATH, queryParam("tagging", v -> true),
                iam("s3:GetObjectTagging", OBJECT, objectMetadata::getObjectTagging))
            .GET(OBJECT_PATH, queryParam("attributes", v -> true), objectMetadata::getObjectAttributes)
            .GET(OBJECT_PATH, queryParam("encryption", v -> true), objectMetadata::getObjectEncryption)
            .GET(OBJECT_PATH, queryParam("restore", v -> true), objectMetadata::getObjectRestore)
            .GET(OBJECT_PATH, queryParam("legal-hold", v -> true), objectMetadata::getObjectLegalHold)
            .GET(OBJECT_PATH, queryParam("object-lock", v -> true), objectMetadata::getObjectLockConfiguration)
            .GET(OBJECT_PATH, queryParam("retention", v -> true), objectMetadata::getObjectRetention)
            .GET(OBJECT_PATH, queryParam("uploadId", v -> true),
                iam("s3:ListMultipartUploadParts", OBJECT, multipartHandler::listParts))
            .PUT(OBJECT_PATH, queryParam("acl", v -> true), objectMetadata::putObjectAcl)
            .PUT(OBJECT_PATH, queryParam("tagging", v -> true),
                iam("s3:PutObjectTagging", OBJECT, objectMetadata::putObjectTagging))
            .PUT(OBJECT_PATH, queryParam("legal-hold", v -> true), objectMetadata::putObjectLegalHold)
            .PUT(OBJECT_PATH, queryParam("retention", v -> true), objectMetadata::putObjectRetention)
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
