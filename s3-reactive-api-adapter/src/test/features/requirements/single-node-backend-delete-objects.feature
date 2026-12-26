@requirement @single-node-backend @s3-api @object-operations
Business Need: Multi-object DeleteObjects behavior against the single-node in-memory backend
  As an S3-compatible client using WebTestClient or the AWS CLI against a single-node
  Magrathea deployment,
  I want a versionless DeleteObjects batch to remove every requested object and honor
  Quiet response suppression,
  So that batch cleanup does not leave listed keys behind or return deleted-key entries
  when the request explicitly asks for a quiet response.

  The declared support remains partial because the single-node backend does not retain
  historical object versions. When a request selects a version, the backend reports
  `NoSuchVersion` for that key instead of treating it as a versionless delete; this
  fail-closed response does not imply version-history support. This requirement also
  validates versionless successful batches, including
  S3's successful treatment of an already-absent key, and the observable
  Quiet=true/false response behavior through both shared-feature runners.

  Rule: DeleteObjects removes each requested versionless key and honors Quiet response suppression

    @implemented-and-validated @REQ-SINGLENODE-EXT-005 @functional-requirement
    Scenario Outline: DeleteObjects removes the requested keys and applies Quiet response suppression
      Given bucket "batch-delete-quiet-archive" exists
      And object "customers/acme/records/delete-batch-a.txt" exists in bucket "batch-delete-quiet-archive" with content "batch member A"
      And object "customers/acme/records/delete-batch-b.txt" exists in bucket "batch-delete-quiet-archive" with content "batch member B"
      When the "<client>" sends a DeleteObjects request for bucket "batch-delete-quiet-archive" with Quiet "<quiet>" for the requested keys
        | customers/acme/records/delete-batch-a.txt |
        | customers/acme/records/delete-batch-b.txt |
      Then the response status is 200
      And the DeleteObjects response reports each requested key only when Quiet is false
        | customers/acme/records/delete-batch-a.txt |
        | customers/acme/records/delete-batch-b.txt |
      And object "customers/acme/records/delete-batch-a.txt" does not appear in the object list for bucket "batch-delete-quiet-archive"
      And object "customers/acme/records/delete-batch-b.txt" does not appear in the object list for bucket "batch-delete-quiet-archive"

      @webclient-required
      Examples: WebTestClient validation
        | client        | quiet |
        | WebTestClient | false |
        | WebTestClient | true  |

      @awscli-required
      Examples: AWS CLI validation
        | client   | quiet |
        | AWS CLI  | false |
        | AWS CLI  | true  |

    @implemented-and-validated @REQ-SINGLENODE-EXT-005 @functional-requirement
    Scenario Outline: DeleteObjects reports an already-absent versionless key as successfully deleted
      Given bucket "batch-delete-absent-archive" exists
      When the "<client>" sends a DeleteObjects request for bucket "batch-delete-absent-archive" with Quiet "false" for the requested keys
        | customers/acme/records/already-absent.txt |
      Then the response status is 200
      And the DeleteObjects response reports each requested key only when Quiet is false
        | customers/acme/records/already-absent.txt |
      And object "customers/acme/records/already-absent.txt" does not appear in the object list for bucket "batch-delete-absent-archive"

      @webclient-required
      Examples: WebTestClient validation
        | client        |
        | WebTestClient |

      @awscli-required
      Examples: AWS CLI validation
        | client  |
        | AWS CLI |

    @implemented-and-validated @REQ-SINGLENODE-EXT-005 @functional-requirement
    Scenario Outline: DeleteObjects reports existing and already-absent versionless keys together
      Given bucket "batch-delete-mixed-archive" exists
      And object "customers/acme/records/present.txt" exists in bucket "batch-delete-mixed-archive" with content "existing batch-delete member"
      When the "<client>" sends a DeleteObjects request for bucket "batch-delete-mixed-archive" with Quiet "false" for the requested keys
        | customers/acme/records/present.txt |
        | customers/acme/records/already-absent.txt |
      Then the response status is 200
      And the DeleteObjects response reports each requested key only when Quiet is false
        | customers/acme/records/present.txt |
        | customers/acme/records/already-absent.txt |
      And object "customers/acme/records/present.txt" does not appear in the object list for bucket "batch-delete-mixed-archive"
      And object "customers/acme/records/already-absent.txt" does not appear in the object list for bucket "batch-delete-mixed-archive"

      @webclient-required
      Examples: WebTestClient validation
        | client        |
        | WebTestClient |

      @awscli-required
      Examples: AWS CLI validation
        | client  |
        | AWS CLI |

  Rule: DeleteObjects reports unavailable selected versions independently from versionless entries

    @implemented-and-validated @REQ-SINGLENODE-EXT-005 @functional-requirement
    Scenario Outline: DeleteObjects does not delete the current object when the selected version is absent
      Given bucket "batch-delete-version-archive" exists
      And object "customers/acme/records/versioned-delete.txt" exists in bucket "batch-delete-version-archive" with content "current object must survive"
      When the "<client>" sends a DeleteObjects request for bucket "batch-delete-version-archive" selecting version "never-created-version" of key "customers/acme/records/versioned-delete.txt" with Quiet "true"
      Then the response status is 200
      And the DeleteObjects response contains error "NoSuchVersion" for key "customers/acme/records/versioned-delete.txt" and version "never-created-version"
      When the object with key "customers/acme/records/versioned-delete.txt" is retrieved in bucket "batch-delete-version-archive" via S3 API
      Then the response status is 200
      And the content is "current object must survive"

      @webclient-required
      Examples: WebTestClient validation
        | client        |
        | WebTestClient |

      @awscli-required
      Examples: AWS CLI validation
        | client  |
        | AWS CLI |

    @implemented-and-validated @REQ-SINGLENODE-EXT-005 @functional-requirement
    Scenario Outline: DeleteObjects reports an unavailable-version error while applying other versionless deletions
      Given bucket "batch-delete-version-mixed-archive" exists
      And object "customers/acme/records/versionless-delete.txt" exists in bucket "batch-delete-version-mixed-archive" with content "remove only the versionless key"
      And object "customers/acme/records/versioned-survivor.txt" exists in bucket "batch-delete-version-mixed-archive" with content "selected-version target must survive"
      When the "<client>" sends a DeleteObjects request for bucket "batch-delete-version-mixed-archive" with Quiet "true" for entries
        | key                                           | versionId             |
        | customers/acme/records/versionless-delete.txt |                       |
        | customers/acme/records/versioned-survivor.txt | never-created-version |
      Then the response status is 200
      And the DeleteObjects response contains error "NoSuchVersion" for key "customers/acme/records/versioned-survivor.txt" and version "never-created-version"
      And the DeleteObjects response reports each requested key only when Quiet is false
        | customers/acme/records/versionless-delete.txt |
      And object "customers/acme/records/versionless-delete.txt" does not appear in the object list for bucket "batch-delete-version-mixed-archive"
      When the object with key "customers/acme/records/versioned-survivor.txt" is retrieved in bucket "batch-delete-version-mixed-archive" via S3 API
      Then the response status is 200
      And the content is "selected-version target must survive"

      @webclient-required
      Examples: WebTestClient validation
        | client        |
        | WebTestClient |

      @awscli-required
      Examples: AWS CLI validation
        | client  |
        | AWS CLI |

    @implemented-and-validated @REQ-SINGLENODE-EXT-005 @functional-requirement
    Scenario Outline: DeleteObjects includes versionless successes alongside selected-version errors when Quiet is false
      Given bucket "batch-delete-version-visible-archive" exists
      And object "customers/acme/records/versionless-visible-delete.txt" exists in bucket "batch-delete-version-visible-archive" with content "visible success entry must be deleted"
      And object "customers/acme/records/versioned-visible-survivor.txt" exists in bucket "batch-delete-version-visible-archive" with content "visible error entry must survive"
      When the "<client>" sends a DeleteObjects request for bucket "batch-delete-version-visible-archive" with Quiet "false" for entries
        | key                                                 | versionId             |
        | customers/acme/records/versionless-visible-delete.txt |                       |
        | customers/acme/records/versioned-visible-survivor.txt | never-created-version |
      Then the response status is 200
      And the DeleteObjects response contains error "NoSuchVersion" for key "customers/acme/records/versioned-visible-survivor.txt" and version "never-created-version"
      And the DeleteObjects response includes successful deletion for key "customers/acme/records/versionless-visible-delete.txt"
      And object "customers/acme/records/versionless-visible-delete.txt" does not appear in the object list for bucket "batch-delete-version-visible-archive"
      When the object with key "customers/acme/records/versioned-visible-survivor.txt" is retrieved in bucket "batch-delete-version-visible-archive" via S3 API
      Then the response status is 200
      And the content is "visible error entry must survive"

      @webclient-required
      Examples: WebTestClient validation
        | client        |
        | WebTestClient |

      @awscli-required
      Examples: AWS CLI validation
        | client  |
        | AWS CLI |
