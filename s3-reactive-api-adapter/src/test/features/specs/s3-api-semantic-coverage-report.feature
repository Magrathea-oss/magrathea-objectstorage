@spec @non-functional-requirement @documentation @s3-api @coverage-reporting
Ability: Evidence-based semantic coverage reporting for the official S3 API surface
  Maintainers need a deterministic operation-level matrix
  so the 111 mapped-route claim cannot be confused with complete S3 compatibility.

  Rule: Generated coverage separates route presence from semantic completion evidence

    @implemented-and-validated @REQ-DOC-001 @architecture @source-hygiene
    Scenario: The generated S3 API matrix classifies all 111 official operations without inventing completion
      Given the canonical S3 API inventory contains 111 distinct operations
      When the semantic coverage report is generated from router mappings and executable requirement tags
      Then every official operation has one matrix row
      And the report distinguishes mapped routes from implemented-and-validated semantic evidence
      And operations without explicit implemented-and-validated evidence remain pending
      And S3 operation evidence is sourced from executable Business Needs in requirements only
      And non-executable SLO tables and status-only boundary probes are not operation evidence
      And runner modes tagged on Scenario Outline examples are reflected in the matrix
      And the committed S3 API coverage report is fresh

    @partial @REQ-DOC-003 @functional-requirement @architecture @source-hygiene
    Scenario: A partial S3 operation stays partial when a separate scenario validates one narrow outcome
      Given the CORS feature retains a partial PutBucketCors operation despite exact validated scenarios and a pending full-contract scenario, while bucket tagging has partial dual-runner requirements plus a validated full-process restart scenario
      When the semantic coverage report is generated from router mappings and executable requirement tags
      Then the PutBucketCors operation remains partial in the generated matrix
      And the GetBucketTagging operation remains partial despite a separate full-process restart scenario
      And the classifier keeps DeleteObjectTagging partial when a matching Business Need is tagged @absent

    @implemented-and-validated @REQ-DOC-005 @non-functional-requirement @documentation @source-hygiene
    Scenario: Restart validation modes match repository, application-context, and process boundaries
      Given the shared restart requirements distinguish repository reload, application-context reload, and full-process restart
      When the semantic coverage report is generated from router mappings and executable requirement tags
      Then the GetBucketTagging matrix row remains partial and lists its validation modes
      And the GetBucketCors matrix row reports a full-process restart rather than a context reload
      And the full-process restart runner launches and stops a separate JVM
      And the repository-reload runner does not claim an application-context or process restart

    @implemented-and-validated @REQ-DOC-002 @architecture @source-hygiene
    Scenario: ARC42 appendix records validation modes declared on Examples blocks
      Given DeleteObjects runner modes are declared on separate Examples blocks
      When the ARC42 Gherkin appendix is generated from shared features
      Then the DeleteObjects scenario metadata lists both client validation modes
      And the committed ARC42 Gherkin appendix is fresh

    @implemented-and-validated @REQ-DOC-004 @non-functional-requirement @documentation @source-hygiene
    Scenario: Production requirement scenarios declare quality classification
      Given shared Gherkin feature sources exist under requirements and specs
      When production requirement scenario classifications are audited
      Then every non-smoke production requirement scenario has a functional or non-functional classification
      And any classification finding identifies its feature path and scenario line
