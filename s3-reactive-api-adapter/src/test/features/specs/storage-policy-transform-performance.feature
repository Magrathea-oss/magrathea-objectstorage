@spec @phase-ep6 @performance @storage-policy @transformation @single-node
Ability: Characterize physical storage transformations without measuring pass-through placeholders
  As a performance maintainer,
  I want the same signed PUT-only workload applied to every real transform subset,
  So that throughput, latency, CPU, memory, worker, and physical-write costs are reported only after semantic correctness is proven.

  This is an intra-Magrathea characterization, not a MinIO comparison. A mode enters measurement
  only after PutObject, committed representation inspection, restart, and exact GetObject prove that
  every configured transformation is physical and reversible. The production retirement default
  remains enabled; the fresh-root diagnostic may disable runtime retirement because it uses only
  never-reused keys and measures foreground transformation work.

  Rule: Semantic and representation gates precede every timed mode

    @REQ-PERF-041 @functional-requirement @non-functional-requirement @performance-characterization @integrity @test-isolation @component-spec-required @implemented-and-validated
    Scenario Outline: Performance preflight rejects a configured but inactive transform
      Given validation mode "component-spec" is selected for requirement "REQ-PERF-041"
      And candidate mode "<mode>" declares forward chain "<forward_chain>"
      When the preflight writes and reads deterministic transform fixtures through production composition
      Then exact logical bytes, plaintext length, ETag, manifest plan, final checksums, and restart readback agree
      And physical evidence "<required_evidence>" exists before the mode receives a timed phase
      And an enabled COMPRESS or CRYPT step with unchanged pass-through evidence aborts the run rather than publishing performance numbers
      And an enabled EC step without policy-derived data and parity shard files aborts the run rather than publishing performance numbers

      Examples: Measurement admission matrix
        | mode                  | forward_chain                    | required_evidence                                             |
        | PLAIN                 | NONE                             | one typed whole-object artifact                               |
        | COMPRESS              | COMPRESS                         | real framed codec output and measured compression ratio       |
        | CRYPT                 | CRYPT                            | authenticated ciphertext envelope without plaintext           |
        | EC_4_2                | ERASURE_CODING                   | explicit data and parity shards with geometry and checksums    |
        | COMPRESS_CRYPT        | COMPRESS,CRYPT                   | ciphertext over real compressed frames                        |
        | COMPRESS_EC           | COMPRESS,ERASURE_CODING          | EC shards over the compressed representation                  |
        | CRYPT_EC              | CRYPT,ERASURE_CODING             | EC shards over authenticated ciphertext                       |
        | PARANOID_MODE         | COMPRESS,CRYPT,ERASURE_CODING    | EC shards over authenticated compressed representation        |

  Rule: One isolated signed curve reports logical and physical work for every admitted subset

    @REQ-PERF-041 @non-functional-requirement @performance-characterization @resource-telemetry @compression @encryption @erasure-coding @sigv4 @real-process @opt-in @transform-performance-required @not-implemented
    Scenario: Signed transform matrix records three repetitions without a cross-product superiority claim
      Given the authorized host is exclusively "pop@192.168.5.161" and not "192.168.5.157"
      And llama-router is stopped, zero llama-server process and zero unrelated container are present, and host interference is sampled throughout the run
      And modes PLAIN, COMPRESS, CRYPT, EC_4_2, COMPRESS_CRYPT, COMPRESS_EC, CRYPT_EC, and PARANOID_MODE run sequentially and alone from fresh roots with identical unrestricted CPU, memory, swap, PID, heap, and active-processor settings
      And every mode uses real loopback TCP, stateless SigV4, one scoped transient principal, one compiled client, one shared bounded filesystem AIO executor, and runtime retirement disabled only for the fresh-root diagnostic
      And deterministic four-MiB fixture families include a highly compressible corpus and a seeded high-entropy corpus with recorded SHA-256 and plaintext ETag
      And each mode records its exact immutable policy, codec implementation and version, compression level, non-secret key-provider and key-generation identifiers, encryption envelope format, EC geometry, transformed length, stripe count, and policy checksum
      When each admitted mode completes a 10 second warm-up and three 12 second unique-key PutObject repetitions at concurrency 1, 4, 8, and 16
      Then every measured phase completes without unexpected response, timeout, admission rejection, integrity failure, out-of-memory error, or process restart
      And no timed interval contains GetObject, DeleteObject, JVM dump, filesystem inspection, cleanup, key rotation, EC repair, healing, reconstruction fault, or retirement work
      And post-phase signed GetObject samples return byte-exact plaintext and post-restart samples execute the committed inverse chain
      And filesystem inspection reports logical input bytes, transformed representation bytes, payload and metadata bytes, compression ratio, encryption expansion, EC stripe and shard counts, padding, parity, sidecars, manifests, and latest references
      And every phase records operations, logical MiB per second, persisted MiB per second, p50, p95, p99, maximum latency, CPU time, RSS, JVM threads, OS tasks, block reads, block writes, throttling, and terminal failures
      And the report compares each transformed mode with the PLAIN control phase-by-phase while separating compressible from high-entropy input
      And signed deletion occurs only after all timed modes, all roots, credentials, key material, containers, raw dumps, signatures, and temporary harness sources are removed, and llama-router plus its listener and model inventory are restored
      And the result makes no claim of saturation, production sizing, general superiority, cross-product parity, stable-media durability, ranged-read performance, multipart performance, distributed EC performance, healing performance, or causal improvement
