@requirement @phase-5 @s3-compatibility
Business Need: S3 bucket CORS configuration readback
  As an S3 API consumer configuring a browser-facing bucket,
  I want PutBucketCors to accept a rule and GetBucketCors to return the configured rule,
  So that I can inspect the stored CORS policy through the S3-compatible API without mistaking configuration readback for browser preflight enforcement.

  Browser-rule behavior follows the AWS S3 User Guide contract for CORS elements and evaluation: https://docs.aws.amazon.com/AmazonS3/latest/userguide/ManageCorsUsing.html and https://docs.aws.amazon.com/AmazonS3/latest/userguide/cors.html (accessed 2026-10-27).

  Rule: CORS configuration readback and browser enforcement remain partial until the shared S3 flows are validated

    @REQ-S3-009-A @implemented-and-validated @functional-requirement @s3-api @cors @webclient-required @awscli-required
    Scenario: PutBucketCors stores one rule that GetBucketCors returns exactly
      Given bucket "cors-config-bucket" exists
      When PutBucketCors is applied to bucket "cors-config-bucket" with the following rule
        | ID             | console-browser-app       |
        | AllowedOrigins | https://console.example.com |
        | AllowedMethods | GET                       |
        | AllowedHeaders | Authorization             |
        | ExposeHeaders  | ETag                      |
        | MaxAgeSeconds  | 300                       |
      Then the response status is 200
      When GetBucketCors is requested for bucket "cors-config-bucket"
      Then the response status is 200
      And GetBucketCors returns exactly the configured CORS rule

  Rule: A bucket without CORS configuration reports the S3 configuration-not-found result

    @REQ-S3-009-L @implemented-and-validated @functional-requirement @s3-api @cors @webclient-required @awscli-required
    Scenario: GetBucketCors returns NoSuchCORSConfiguration when the bucket has no CORS rule
      Given bucket "cors-unconfigured-bucket" exists
      When GetBucketCors is requested for bucket "cors-unconfigured-bucket"
      Then the response status is 404
      And the service error code is "NoSuchCORSConfiguration"

  Rule: A matching browser preflight and actual S3 response expose the configured CORS permissions

    @implemented-and-validated @REQ-S3-009-B @functional-requirement @s3-api @cors @webclient-required @awscli-required
    Scenario: The configured rule allows a browser preflight and a byte-exact GetObject response
      Given bucket "cors-browser-bucket" exists
      And object "records/browser.txt" is stored in bucket "cors-browser-bucket" with body "browser-readable-object"
      When PutBucketCors is applied to bucket "cors-browser-bucket" with the following rule
        | ID             | console-browser-app         |
        | AllowedOrigins | https://console.example.com |
        | AllowedMethods | GET                         |
        | AllowedHeaders | Authorization               |
        | ExposeHeaders  | ETag                        |
        | MaxAgeSeconds  | 300                         |
      Then the response status is 200
      When GetBucketCors is requested for bucket "cors-browser-bucket"
      Then the response status is 200
      And GetBucketCors returns exactly the configured CORS rule
      When a browser preflight requests method "GET" and header "Authorization" for object "records/browser.txt" in bucket "cors-browser-bucket" from origin "https://console.example.com"
      Then the response status is 200
      And the HTTP response header "Access-Control-Allow-Origin" is "https://console.example.com"
      And the HTTP response header "Access-Control-Allow-Methods" is "GET"
      And the HTTP response header "Access-Control-Allow-Headers" is "Authorization"
      And the HTTP response header "Access-Control-Max-Age" is "300"
      When a browser GET requests object "records/browser.txt" in bucket "cors-browser-bucket" from origin "https://console.example.com"
      Then the response status is 200
      And the response body is "browser-readable-object"
      And the HTTP response header "Access-Control-Allow-Origin" is "https://console.example.com"
      And the HTTP response header "Access-Control-Expose-Headers" is "ETag"

    @implemented-and-validated @REQ-S3-009-C @functional-requirement @s3-api @cors @webclient-required @awscli-required
    Scenario Outline: A browser preflight outside the configured origin, method, or header permissions is forbidden
      Given bucket "cors-denied-preflight-bucket" exists
      When PutBucketCors is applied to bucket "cors-denied-preflight-bucket" with the following rule
        | ID             | console-browser-app         |
        | AllowedOrigins | https://console.example.com |
        | AllowedMethods | GET                         |
        | AllowedHeaders | Authorization               |
        | ExposeHeaders  | ETag                        |
        | MaxAgeSeconds  | 300                         |
      Then the response status is 200
      When a browser preflight requests method "<method>" and header "<header>" for object "records/browser.txt" in bucket "cors-denied-preflight-bucket" from origin "<origin>"
      Then the response status is 403
      And the service error code is "AccessForbidden"
      And the response header "Access-Control-Allow-Origin" is absent
      And the response header "Access-Control-Allow-Methods" is absent
      And the response header "Access-Control-Allow-Headers" is absent
      And the response header "Access-Control-Max-Age" is absent

      Examples:
        | origin                         | method | header          |
        | https://attacker.example.net   | GET    | Authorization    |
        | https://console.example.com    | PUT    | Authorization    |
        | https://console.example.com    | GET    | X-Not-Allowed    |

    @implemented-and-validated @REQ-S3-009-D @functional-requirement @s3-api @cors @webclient-required @awscli-required
    Scenario: A wildcard CORS rule grants wildcard browser access without enabling credentialed access
      Given bucket "cors-wildcard-bucket" exists
      And object "records/public.txt" is stored in bucket "cors-wildcard-bucket" with body "wildcard-readable-object"
      When PutBucketCors is applied to bucket "cors-wildcard-bucket" with the following rule
        | ID             | public-browser-app |
        | AllowedOrigins | *                  |
        | AllowedMethods | GET                |
        | AllowedHeaders | *                  |
        | ExposeHeaders  | ETag               |
        | MaxAgeSeconds  | 60                 |
      Then the response status is 200
      When a browser preflight requests method "GET" and header "X-Request-Trace" for object "records/public.txt" in bucket "cors-wildcard-bucket" from origin "https://client.example.net"
      Then the response status is 200
      And the HTTP response header "Access-Control-Allow-Origin" is "*"
      And the HTTP response header "Access-Control-Allow-Methods" is "GET"
      And the HTTP response header "Access-Control-Allow-Headers" is "X-Request-Trace"
      And the HTTP response header "Access-Control-Max-Age" is "60"
      And the response header "Access-Control-Allow-Credentials" is absent
      When a browser GET requests object "records/public.txt" in bucket "cors-wildcard-bucket" from origin "https://client.example.net"
      Then the response status is 200
      And the response body is "wildcard-readable-object"
      And the HTTP response header "Access-Control-Allow-Origin" is "*"
      And the HTTP response header "Access-Control-Expose-Headers" is "ETag"
      And the response header "Access-Control-Allow-Credentials" is absent

    @implemented-and-validated @REQ-S3-009-E @functional-requirement @s3-api @cors @webclient-required @awscli-required
    Scenario: A browser GET from an unconfigured origin returns the object without CORS permissions
      Given bucket "cors-denied-origin-bucket" exists
      And object "records/private.txt" is stored in bucket "cors-denied-origin-bucket" with body "origin-restricted-object"
      When PutBucketCors is applied to bucket "cors-denied-origin-bucket" with the following rule
        | ID             | console-browser-app         |
        | AllowedOrigins | https://console.example.com |
        | AllowedMethods | GET                         |
        | AllowedHeaders | Authorization               |
        | ExposeHeaders  | ETag                        |
        | MaxAgeSeconds  | 300                         |
      Then the response status is 200
      When a browser GET requests object "records/private.txt" in bucket "cors-denied-origin-bucket" from origin "https://attacker.example.net"
      Then the response status is 200
      And the response body is "origin-restricted-object"
      And the response header "Access-Control-Allow-Origin" is absent
      And the response header "Access-Control-Allow-Methods" is absent
      And the response header "Access-Control-Allow-Headers" is absent
      And the response header "Access-Control-Expose-Headers" is absent

  Rule: Invalid CORS rules do not replace the bucket's last accepted browser permissions

    @implemented-and-validated @REQ-S3-009-H @functional-requirement @s3-api @cors @webclient-required @awscli-required
    Scenario: PutBucketCors rejects an unsupported method and preserves the accepted rule
      Given bucket "cors-invalid-method-bucket" exists
      And bucket "cors-invalid-method-bucket" has this CORS rule already configured
        | ID             | console-browser-app         |
        | AllowedOrigins | https://console.example.com |
        | AllowedMethods | GET                         |
        | AllowedHeaders | Authorization               |
        | ExposeHeaders  | ETag                        |
        | MaxAgeSeconds  | 300                         |
      Then the response status is 200
      When PutBucketCors is attempted for bucket "cors-invalid-method-bucket" with unsupported method "TRACE"
      Then the response status is 400
      And the service error code is "InvalidRequest"
      When GetBucketCors is requested for bucket "cors-invalid-method-bucket"
      Then the response status is 200
      And GetBucketCors returns exactly the configured CORS rule

    @implemented-and-validated @REQ-S3-009-I @functional-requirement @s3-api @cors @webclient-required @awscli-required
    Scenario Outline: PutBucketCors accepts each method supported by S3
      Given bucket "cors-supported-method-bucket" exists
      When PutBucketCors is applied to bucket "cors-supported-method-bucket" with the following rule
        | ID             | browser-app                 |
        | AllowedOrigins | https://console.example.com |
        | AllowedMethods | <method>                     |
        | AllowedHeaders | Authorization               |
        | ExposeHeaders  | ETag                        |
        | MaxAgeSeconds  | 300                         |
      Then the response status is 200
      When GetBucketCors is requested for bucket "cors-supported-method-bucket"
      Then the response status is 200
      And GetBucketCors returns exactly the configured CORS rule

      Examples:
        | method |
        | GET    |
        | PUT    |
        | HEAD   |
        | POST   |
        | DELETE |

  Rule: When several CORS rules match, their configuration order determines the browser permissions returned

    @implemented-and-validated @REQ-S3-009-J @functional-requirement @s3-api @cors @webclient-required @awscli-required
    Scenario: A browser preflight and object response use the first matching ordered CORS rule
      Given bucket "cors-rule-order-bucket" exists
      And object "records/rule-order.txt" is stored in bucket "cors-rule-order-bucket" with body "ordered-cors-rule-bytes"
      When PutBucketCors is applied to bucket "cors-rule-order-bucket" with these ordered rules
        | ID                 | AllowedOrigins              | AllowedMethods | AllowedHeaders | ExposeHeaders | MaxAgeSeconds |
        | first-matching     | https://console.example.com | GET            | Authorization | ETag          | 123           |
        | second-matching    | https://console.example.com | GET            | Authorization | X-Secondary   | 456           |
      Then the response status is 200
      When GetBucketCors is requested for bucket "cors-rule-order-bucket"
      Then the response status is 200
      And GetBucketCors returns exactly the configured CORS rules in order
      When a browser preflight requests method "GET" and header "Authorization" for object "records/rule-order.txt" in bucket "cors-rule-order-bucket" from origin "https://console.example.com"
      Then the response status is 200
      And the HTTP response header "Access-Control-Allow-Headers" is "Authorization"
      And the HTTP response header "Access-Control-Max-Age" is "123"
      When a browser GET requests object "records/rule-order.txt" in bucket "cors-rule-order-bucket" from origin "https://console.example.com"
      Then the response status is 200
      And the response body is "ordered-cors-rule-bytes"
      And the HTTP response header "Access-Control-Expose-Headers" is "ETag"

  Rule: A single wildcard in an allowed origin matches only origins within its configured domain

    @implemented-and-validated @REQ-S3-009-K @functional-requirement @s3-api @cors @webclient-required @awscli-required
    Scenario: A subdomain wildcard allows matching origins but not unrelated browser origins
      Given bucket "cors-subdomain-wildcard-bucket" exists
      And object "records/subdomain.txt" is stored in bucket "cors-subdomain-wildcard-bucket" with body "wildcard-domain-object"
      When PutBucketCors is applied to bucket "cors-subdomain-wildcard-bucket" with the following rule
        | ID             | subdomain-browser-app       |
        | AllowedOrigins | https://*.example.com        |
        | AllowedMethods | GET                         |
        | AllowedHeaders | Authorization               |
        | ExposeHeaders  | ETag                        |
        | MaxAgeSeconds  | 240                         |
      Then the response status is 200
      When a browser preflight requests method "GET" and header "Authorization" for object "records/subdomain.txt" in bucket "cors-subdomain-wildcard-bucket" from origin "https://console.example.com"
      Then the response status is 200
      And the HTTP response header "Access-Control-Allow-Origin" is "https://console.example.com"
      When a browser preflight requests method "GET" and header "Authorization" for object "records/subdomain.txt" in bucket "cors-subdomain-wildcard-bucket" from origin "https://console.example.net"
      Then the response status is 403
      And the service error code is "AccessForbidden"
      And the response header "Access-Control-Allow-Origin" is absent
      When a browser GET requests object "records/subdomain.txt" in bucket "cors-subdomain-wildcard-bucket" from origin "https://console.example.com"
      Then the response status is 200
      And the response body is "wildcard-domain-object"
      And the HTTP response header "Access-Control-Allow-Origin" is "https://console.example.com"
      When a browser GET requests object "records/subdomain.txt" in bucket "cors-subdomain-wildcard-bucket" from origin "https://console.example.net"
      Then the response status is 200
      And the response body is "wildcard-domain-object"
      And the response header "Access-Control-Allow-Origin" is absent

  Rule: CORS responses identify every browser request input that changes cached permissions

    @implemented-and-validated @REQ-S3-009-G @functional-requirement @non-functional-requirement @s3-api @cors @cache-safety @webclient-required @awscli-required
    Scenario: CORS responses vary by each request value that controls browser permission
      Given bucket "cors-cache-variance-bucket" exists
      And object "records/cacheable.txt" is stored in bucket "cors-cache-variance-bucket" with body "cache-variance-bytes"
      Given bucket "cors-cache-variance-bucket" has this CORS rule already configured
        | ID             | console-browser-app         |
        | AllowedOrigins | https://console.example.com |
        | AllowedMethods | GET                         |
        | AllowedHeaders | Authorization               |
        | ExposeHeaders  | ETag                        |
        | MaxAgeSeconds  | 300                         |
      Then the response status is 200
      When a browser preflight requests method "GET" and header "Authorization" for object "records/cacheable.txt" in bucket "cors-cache-variance-bucket" from origin "https://console.example.com"
      Then the response status is 200
      And the preflight Vary response fields include "Origin", "Access-Control-Request-Method", and "Access-Control-Request-Headers"
      When a browser preflight requests method "PUT" and header "Authorization" for object "records/cacheable.txt" in bucket "cors-cache-variance-bucket" from origin "https://console.example.com"
      Then the response status is 403
      And the service error code is "AccessForbidden"
      And the preflight Vary response fields include "Origin", "Access-Control-Request-Method", and "Access-Control-Request-Headers"
      When a browser GET requests object "records/cacheable.txt" in bucket "cors-cache-variance-bucket" from origin "https://console.example.com"
      Then the response status is 200
      And the response body is "cache-variance-bytes"
      And the actual CORS response Vary fields include "Origin"
      When a browser GET requests object "records/cacheable.txt" in bucket "cors-cache-variance-bucket" from origin "https://other.example.net"
      Then the response status is 200
      And the response body is "cache-variance-bytes"
      And the response header "Access-Control-Allow-Origin" is absent
      And the actual CORS response Vary fields include "Origin"

  Rule: Deleting CORS configuration removes browser permissions without changing S3 object data

    @implemented-and-validated @REQ-S3-009-F @functional-requirement @s3-api @cors @webclient-required @awscli-required
    Scenario: DeleteBucketCors removes the configured rule while preserving object reads
      Given bucket "cors-delete-bucket" exists
      And object "records/retained.txt" is stored in bucket "cors-delete-bucket" with body "retained-object-bytes"
      Given bucket "cors-delete-bucket" has this CORS rule already configured
        | ID             | console-browser-app         |
        | AllowedOrigins | https://console.example.com |
        | AllowedMethods | GET                         |
        | AllowedHeaders | Authorization               |
        | ExposeHeaders  | ETag                        |
        | MaxAgeSeconds  | 300                         |
      Then the response status is 200
      When a browser preflight requests method "GET" and header "Authorization" for object "records/retained.txt" in bucket "cors-delete-bucket" from origin "https://console.example.com"
      Then the response status is 200
      And the HTTP response header "Access-Control-Allow-Origin" is "https://console.example.com"
      When DeleteBucketCors is requested for bucket "cors-delete-bucket"
      Then the response status is 204
      When GetBucketCors is requested for bucket "cors-delete-bucket"
      Then the response status is 404
      And the service error code is "NoSuchCORSConfiguration"
      When a browser preflight requests method "GET" and header "Authorization" for object "records/retained.txt" in bucket "cors-delete-bucket" from origin "https://console.example.com"
      Then the response status is 403
      And the service error code is "AccessForbidden"
      And the response header "Access-Control-Allow-Origin" is absent
      When a browser GET requests object "records/retained.txt" in bucket "cors-delete-bucket" from origin "https://console.example.com"
      Then the response status is 200
      And the response body is "retained-object-bytes"
      And the response header "Access-Control-Allow-Origin" is absent

  Rule: AllowedHeaders wildcard matching returns only matching request headers specified by the browser

    @implemented-and-validated @REQ-S3-009-N @functional-requirement @s3-api @cors @webclient-required @awscli-required
    Scenario Outline: An Amazon-specific header wildcard permits and echoes each requested S3 header
      Given bucket "cors-amz-header-bucket" exists
      And object "records/headers.txt" is stored in bucket "cors-amz-header-bucket" with body "cors-header-wildcard-object"
      When PutBucketCors is applied to bucket "cors-amz-header-bucket" with the following rule
        | ID             | amz-header-browser-app       |
        | AllowedOrigins | https://console.example.com  |
        | AllowedMethods | PUT                          |
        | AllowedHeaders | x-amz-*                      |
        | ExposeHeaders  | ETag                         |
        | MaxAgeSeconds  | 300                          |
      Then the response status is 200
      When a browser preflight requests method "PUT" and header "<header>" for object "records/headers.txt" in bucket "cors-amz-header-bucket" from origin "https://console.example.com"
      Then the response status is 200
      And the HTTP response header "Access-Control-Allow-Origin" is "https://console.example.com"
      And the HTTP response header "Access-Control-Allow-Methods" is "PUT"
      And the HTTP response header "Access-Control-Allow-Headers" is "<header>"

      Examples:
        | header                 |
        | x-amz-date             |
        | x-amz-content-sha256   |

  Rule: An explicitly allowed preflight returns the pinned Amazon S3 response headers
    Contract reference: https://docs.aws.amazon.com/AmazonS3/latest/userguide/testing-cors.html
    Retrieved 2026-10-27; reference HTML SHA-256: 669a7ca6625d139b0a6085f25586fa65c26d7379d654668aa836ec682251387b

    @implemented-and-validated @REQ-S3-009-O @functional-requirement @s3-api @cors @browser-credentials @webclient-required @awscli-required
    Scenario: An allowed explicit-origin browser exchange returns the documented credential response headers
      Given bucket "cors-documentation-bucket" exists
      And object "records/credentialed.txt" is stored in bucket "cors-documentation-bucket" with body "credential-boundary-object"
      When PutBucketCors is applied to bucket "cors-documentation-bucket" with the following rule
        | ID             | aws-user-guide-testing-cors       |
        | AllowedOrigins | http://www.example1.com           |
        | AllowedMethods | GET,PUT,POST,DELETE               |
        | AllowedHeaders | Authorization                     |
        | ExposeHeaders  | x-amz-meta-custom-header          |
      Then the response status is 200
      When a browser preflight requests method "PUT" and header "Authorization" for object "records/credentialed.txt" in bucket "cors-documentation-bucket" from origin "http://www.example1.com"
      Then the response status is 200
      And the HTTP response header "Access-Control-Allow-Origin" is "http://www.example1.com"
      And the HTTP response header "Access-Control-Allow-Methods" is "GET, PUT, POST, DELETE"
      And the HTTP response header "Access-Control-Allow-Headers" is "Authorization"
      And the HTTP response header "Access-Control-Expose-Headers" is "x-amz-meta-custom-header"
      And the HTTP response header "Access-Control-Allow-Credentials" is "true"
      And the preflight Vary response fields include "Origin", "Access-Control-Request-Method", and "Access-Control-Request-Headers"
      When a browser GET requests object "records/credentialed.txt" in bucket "cors-documentation-bucket" from origin "http://www.example1.com"
      Then the response status is 200
      And the response body is "credential-boundary-object"
      And the HTTP response header "Access-Control-Allow-Origin" is "http://www.example1.com"
      And the HTTP response header "Access-Control-Expose-Headers" is "x-amz-meta-custom-header"
      And the HTTP response header "Access-Control-Allow-Credentials" is "true"

  Rule: Full browser interoperability enforces explicit, subdomain, and wildcard origins across all five S3 methods and documented request headers

    @REQ-S3-009-M @implemented-and-validated @functional-requirement @s3-api @cors @browser-credentials @all-methods @all-request-headers @webclient-required
    Scenario: PutBucketCors and browser exchanges conform to the complete S3 CORS contract
      Given bucket "cors-contract-bucket" exists
      And object "records/credentials.txt" is stored in bucket "cors-contract-bucket" with body "credential-boundary-object"
      When PutBucketCors installs ordered rules for explicit and wildcard origins, all five S3-supported methods, and the documented request headers
      And the S3 client exercises every configured origin, method, and requested-header combination with credentials enabled and disabled
      Then GetBucketCors returns the exact ordered rules that govern those browser requests
      And allowed browser exchanges expose the exact CORS response headers required by the pinned S3 contract
      And denied browser exchanges expose no access-control permission headers and do not expose object bytes to browser script
      And credentialed browser requests follow the pinned S3 contract for matching origins without allowing wildcard origins to grant credentials
