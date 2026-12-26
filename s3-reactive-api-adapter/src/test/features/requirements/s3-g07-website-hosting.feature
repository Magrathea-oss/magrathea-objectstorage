@business-need @requirement @s3-api @single-node @storage-engine @g07 @website
Business Need: S3 Static Website Hosting serves real IndexDocument, ErrorDocument, object redirects, and RedirectAllRequestsTo across restart
  As an S3 operator and web client,
  I want buckets configured with PutBucketWebsite to serve real stored IndexDocument HTML pages,
  subdirectory index redirects, object-level x-amz-website-redirect-location 301 redirects,
  stored ErrorDocument payloads on 404, and RedirectAllRequestsTo 301 redirects on both
  path-hosted (/_website/{bucket}) and virtual-hosted ({bucket}.s3-website.*) endpoints across full server restarts.

  @REQ-S3-G07-WEB-001 @functional-requirement @non-functional-requirement @website @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutBucketWebsite with IndexDocument and ErrorDocument serves stored HTML, subdirectory redirects, object redirects, and real 404 ErrorDocument across restart
    Given a live storage-engine Object Storage server for S3 static website hosting
    When the client uploads index.html, docs/index.html, errors/404.html, and a redirected key, applies PutBucketWebsite, and restarts the server
    Then GET and HEAD on root, subdirectory, virtual-hosted endpoint, object redirect, and missing keys serve exact stored HTML, 302/301 redirects, and 404 ErrorDocument
    And after DeleteBucketWebsite the website endpoint returns 404 NoSuchWebsiteConfiguration

  @REQ-S3-G07-WEB-002 @functional-requirement @non-functional-requirement @website @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutBucketWebsite with RedirectAllRequestsTo emits 301 redirects with configured host and protocol across restart
    Given a live storage-engine Object Storage server for S3 static website hosting
    When the client configures RedirectAllRequestsTo host "www.example.org" with protocol "https" via PutBucketWebsite and restarts the server
    Then GET and HEAD on both path-hosted and virtual-hosted website endpoints return 301 Moved Permanently to "https://www.example.org"
