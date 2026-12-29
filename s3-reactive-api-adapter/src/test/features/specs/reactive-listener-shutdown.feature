@spec @reactive-execution @lifecycle @restart-safety @non-functional-requirement
Ability: Repeated S3 listener shutdown must finish after served requests
  A context restart must not hang when a graceful Netty listener stops immediately
  after completing real S3 requests. The validation runs in a separately isolated JVM
  so a stuck close cannot hang the Cucumber runner. A finite experiment does not
  certify shutdown with in-flight uploads, every resource drain, or production HA.

  @REQ-RX-SHUTDOWN-001 @component-spec-required @implemented-and-validated
  Scenario: Eight live S3 contexts serve requests and close within a finite process deadline
    Given a separate Java 21 process starts eight security-disabled S3 listener contexts in sequence
    When each real listener serves a ListBuckets request and its context closes gracefully
    Then the process exits successfully within 90 seconds after all eight closes
    And the receipt records eight successful requests and eight completed context closes
