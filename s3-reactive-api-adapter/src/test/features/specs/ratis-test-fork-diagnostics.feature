@spec @non-functional-requirement @observability @ratis @test-infrastructure
Ability: Capture fatal Ratis diagnostics from isolated test forks
  Maintainers need the cluster-control test suite to preserve the cause when
  Ratis terminates a fork, rather than reporting only a Surefire exit code. The
  test-only logging provider must not alter production logging or suppress the
  nonzero process exit.

  @REQ-RATIS-TEST-DIAGNOSTICS-001 @implemented-and-validated
  Scenario: A fatal Ratis termination in a child JVM reports its cause and exits nonzero
    Given a separate JVM has the cluster-control test runtime classpath
    When the child invokes Ratis termination with a simulated startup failure
    Then the child exits with status 1 within ten seconds
    And its captured error output identifies the Ratis termination and the original failure
