@ka6-public-proof @adr-0145 @requirement
Feature: Wave 6 (KA-6) Scientific Multi-Regime Sustained Benchmark Harness, CPU-per-Request Telemetry, Post-Quantum Pipeline Matrix, and Ratis HA3 Failure Convergence

  @REQ-PROOF-001 @REQ-PROOF-002 @REQ-PROOF-003 @REQ-PROOF-004 @non-functional-requirement @performance-requirement @implemented-and-validated
  Scenario: Scientific benchmark harness executes steady-state windows, POSIX_FADV_DONTNEED cold-disk reads, high-cardinality LSM scaling, and the 5-policy Post-Quantum PARANOID_MODE matrix with SHA-256 provenance
    Given a live secured Magrathea server configured with "PLAIN", "STANDARD", "ZSTD", "AES_GCM", and Post-Quantum "PARANOID_MODE" storage policies
    When "scripts/benchmarks/run-sustained-suite.sh" executes with "ka6_host_interference_sampler.py" monitoring foreign CPU processes
    Then Regime 1 records multi-window throughput, P50/P95/P99/P99.9 latencies, RSS RAM, and positive per-request "cpuMsPerReq" telemetry with zero request errors
    And Regime 2 evicts OS page-cache pages via "POSIX_FADV_DONTNEED" and records verified cold-disk vs hot-cache read throughput
    And Regime 3 scales bucket cardinality on "OrderedDiskReferenceIndex" with bounded RSS and sub-20ms indexed secondary tag search
    And Regime 4 verifies 100 percent byte integrity across "PLAIN", "STANDARD", "ZSTD", "AES_GCM", and Post-Quantum "PARANOID_MODE" while recording hardware SHA-256 provenance and host-interference TSV audit

  @REQ-PROOF-005 @non-functional-requirement @reliability-requirement @implemented-and-validated
  Scenario: Regime 5 three-voter UUID-bound mTLS Ratis HA3 cluster sustains zero-loss quorum commits across live follower failure and converges upon voter restart
    Given a real three-voter UUID-bound mTLS Ratis HA3 cluster with voters "A", "B", and "C"
    When continuous object publications commit across the cluster while voter "B" is stopped mid-stream and subsequently restarted
    Then 100 percent of quorum publications during voter "B" outage succeed with zero data loss and restarted voter "B" converges to the authoritative Raft log index
