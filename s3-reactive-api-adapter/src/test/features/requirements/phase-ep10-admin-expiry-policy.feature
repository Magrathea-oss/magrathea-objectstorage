@requirement @phase-ep10 @admin-control-plane @business-need
Business Need: Operate the consensus multipart expiry policy through the Admin Control Plane
  ADR 0107 makes the idle-age expiry policy a consensus-authoritative decision: it is committed
  through the cluster control log by an admin-only command and reported by the Admin Control
  Plane. Administrators must be able to commit a versioned policy, read back the committed policy
  with its stable digest, and observe sanitized multipart expiry activity without exposing object
  contents, part payloads, or any S3 behavior. The S3 API is unchanged by this surface.

  Validation roles:
    - Admin API contract validation observes the production AdminRouter HTTP contracts on a live
      fixed-cluster node.
    - Packaged cluster validation runs against the fixed A/B/C host-network environment with
      calendar maintenance active.

  Rule: The Admin Control Plane commits and reports the versioned multipart expiry policy

    @REQ-CLUSTER-056 @functional-requirement @non-functional-requirement @admin-api @storage-policy @multipart @expiry @policy @young-upload-safety @observability @webclient @implemented-and-validated
    Scenario: An administrator commits a versioned idle-age policy and every node reports the committed policy and sanitized expiry activity
      Given validation mode "packaged-ha-webtestclient" is selected for requirement "REQ-CLUSTER-056"
      And the same packaged fixed cluster and TLS load-balanced endpoint are healthy
      And no multipart expiry policy is committed yet
      When an Admin API client requests GET "/admin/expiry-policy" on the node A admin port
      Then the Admin API response status is 200 with content type "application/json"
      And the response reports the cluster-multipart-expiry task as calendar-enabled with no committed policy
      When an Admin API client commits multipart expiry policy version 1 with an idle age of exactly ten seconds through the node A admin port
      Then the commit response is accepted and reports the committed policy version 1, idle age ten seconds, and a stable policy digest
      And an Admin API client requesting GET "/admin/expiry-policy" on the node B admin port reports the same committed policy version, idle age, and digest
      And an Admin API client requesting GET "/admin/expiry-policy" on the node C admin port reports the same committed policy version, idle age, and digest
      And the response reports sanitized expiry counters with no object keys, part payloads, or upload contents
      When an Admin API client commits multipart expiry policy version 1 with an idle age of zero seconds through the node A admin port
      Then the Admin API response status is 400 and the previously committed policy is unchanged

    @REQ-CLUSTER-056 @functional-requirement @admin-api @storage-policy @multipart @expiry @policy @admin-api-contract-required @implemented-and-validated
    Scenario: A single-node deployment without the cluster profile reports the expiry policy surface as unavailable
      Given the Admin API runs with profile "storage-engine"
      And no cluster control plane is configured
      When an Admin API client requests GET "/admin/expiry-policy"
      Then the Admin API response status is 503 with a report-unavailable body identifying the multipart expiry policy surface as not configured
