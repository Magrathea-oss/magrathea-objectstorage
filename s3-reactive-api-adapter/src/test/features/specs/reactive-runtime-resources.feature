@spec @reactive-execution @non-functional-requirement @observability @lifecycle @partial
Ability: Identify execution resources in the selected production composition
  RXD-005 needs observations of actual application resources, not an inference from dependency names.
  The baseline uses an unchanged Docker-built bootstrap JAR in isolated Linux Java 21 processes.
  For resource sampling, a diagnostic main calls the production MagratheaApplication.createApplication factory with only
  MagratheaApplication as its primary source. Its classpath contains the extracted packaged classes,
  packaged libraries and the diagnostic class, never the Maven test classpath or acceptance beans.
  Reflection observes existing objects; it neither installs executors nor disposes shared schedulers.
  Each profile must have one unambiguous S3MultipartPartStore bean. In cluster mode the historical
  clusterMultipartPartReclaimStore and clusterS3MultipartPartStore names identify that single bean
  through a Spring alias, not two definitions or a primary-candidate workaround. The S3 multipart
  handler and the calendar expiry provider must receive the same reclaim-capable store instance.
  Diagnostic flags expose two processors and allow inspection of java.util.concurrent wrappers.
  A daemon observer samples already-created singletons during startup without adding Spring beans;
  missed, unreadable and traversal-limited resources remain explicit observation gaps.
  Concrete SSL-context subclasses are identified through their actual SslContext hierarchy, so names
  such as OpenSslServerContext are not mistaken for an absent TLS provider.
  Each JVM uses separate filesystem, identity, Ratis, object, temporary and runtime roots.
  The packaged minio-standard, local-disk-0 and default-diskset YAML catalogs remain unchanged.
  Temporary SigV4 credentials select the file audit sink and a temporary local KMS key file.
  The health calendar remains enabled with an annual January 1 UTC schedule and zero jitter to
  isolate this foreground baseline; it does not validate maintenance dispatch or its default schedule.
  Three-node networking uses real loopback TCP, fixed A/B/C UUIDs and separate control/data mTLS keys.
  AWS CLI uses one client attempt; every node must return the exact deterministic object bytes.
  The Admin /admin/health response reports status "ok", mode "configuration-as-code" and its self link;
  this identifies API/catalog liveness, not backend readiness or cluster quorum.
  A forced cleanup after an observation deadline is reported, never called successful resource drain.
  These observations do not certify every profile, native operation, input envelope or failure path.
  A separate ordinary-launcher check uses java -jar with no diagnostic class or test classpath,
  validates the same S3 bytes and Admin liveness, then requests SIGTERM and records process exit.
  Neither a zero exit nor a handled shutdown signal certifies native resource drain.
  These checks do not implement RX-01, establish a memory budget or promote S3 or EP-10 compatibility.

  Rule: The remaining RX-00 work is finite and separate from runtime remediation
    Twelve review batches organize the existing frozen inventory; they are not twelve defects or
    permission to omit low-use code. Their identifiers name review obligations, not new requirements.
    The 145 file-ledger anchors, their called helpers and the rest of the 659-file production snapshot
    remain included. Source fields and types are not automatically independent execution obligations.
    Each relevant boundary needs its caller/profile/trigger, assembly/subscription/onNext placement,
    success/empty/error/cancellation/retry paths, startup/stop owner and evidenced disposition.

    RXD-002/C1 covers S3/Admin entry points, metadata/payload persistence and enumeration callers.
    RXD-002/C2 covers cluster coordination, transport ports, consensus, codecs and generated dispatch.
    RXD-002/C3 covers calendar providers, startup/catalog reconstruction and lifecycle adapters.
    RXD-002/C4 covers crypto/transform/fault helpers, inherited/default/legacy overloads and review of
    the remaining non-ledger sources; no-keyword, disabled and apparently pure code is not waived.

    RXD-005/L1 identifies actual HTTP/data-gRPC/Ratis resources, per-JVM sharing and effective overrides.
    RXD-005/L2 identifies DNS and control/data TLS providers, bounded configuration loading and native
    ownership; direct loopback resolution does not exercise DNS, and SSL class identity is not release.
    RXD-005/L3 identifies mandatory audit versus logging, metrics and optional tracing/exporter ownership.
    RXD-005/L4 distinguishes normal idle close from partial construction, startup failure, cancellation
    and shutdown with work still admitted. A captured executor that is not terminated remains explicit,
    even if context close returns or a later process exits. A pool and its delegating wrappers must not
    be counted as independent worker budgets; zero SynchronousQueue capacity does not bound threads.
    Resources outside the bounded observer traversal, including scheduler beans and transient per-call
    clients, remain coverage gaps even when the observer reports no reflection exception.

    RXD-006/B1 defines request/body/metadata admission, copies, retained bytes and terminal reservations.
    RXD-006/B2 defines shared local AIO/read/native and maintenance count/byte/time/cleanup allowances.
    RXD-006/B3 defines cluster stream/frame/codec/state/retry vectors and committed-but-reply-lost outcomes.
    RXD-006/B4 defines startup/catalog, CPU/crypto/fault and audit/logging/exporter retention and drain.
    Every vector needs justified active/pending/input/retained-byte/deadline/retry/drain dimensions,
    units, scope, pre-effect admission, rejection, cancellation and protected terminal ownership.
    Missing values stay unknown, not zero or copied worker counts. PROP-EXPIRY is design-approved only.

    These baseline scenarios cover both product profile combinations and one Admin bind failure,
    not all twelve batches. Each batch closes only with boundary-specific evidence for its stated scope;
    recording the list, refreshing a report or passing an idle sample cannot close a technical gate.
    Corrections and their semantic runtime acceptance remain in their owning waves; a current defect
    can receive an explicit future-wave disposition without requiring its repair inside RX-00.
    Full HA recovery, physical-expiry implementation and performance acceptance remain separate work.

    @REQ-RX-011 @runtime-baseline @partial
    Scenario Outline: Real profile resources are sampled before and after an S3 workload and context shutdown
      Given RX-00 runtime validation uses the Docker-built bootstrap artifact
      And profile "<profile>" runs in "<nodes>" isolated JVMs beneath "target/rx00-runtime-resources"
      When the production listeners serve the RX-00 resource baseline workload
      Then bucket "rx00-resource-baseline" contains the exact 8192-byte object "fixtures/resources-8k.bin"
      And Admin health is read from each real listener without exposing a diagnostic endpoint
      And multipart requests and cluster expiry share one unambiguous part-store bean
      And the resource receipt identifies packaged library hashes, selected beans and observed executors
      And HTTP resources are distinguished from data gRPC and relocated Ratis resources
      And context-close return, executor termination samples and process exit are recorded separately
      And baseline observations do not approve numerical budgets, native residuals or RX-01

      Examples:
        | profile                | nodes |
        | storage-engine         | 1     |
        | storage-engine,cluster | 3     |

    @REQ-RX-013 @runtime-baseline @partial
    Scenario: The ordinary packaged cluster launcher serves the same foreground workflow without an observer
      Given RX-00 runtime validation uses the Docker-built bootstrap artifact
      And profile "storage-engine,cluster" runs in "3" isolated JVMs beneath "target/rx00-runtime-resources"
      When ordinary java -jar processes serve the RX-00 resource baseline workload
      Then bucket "rx00-resource-baseline" contains the exact 8192-byte object "fixtures/resources-8k.bin"
      And Admin health is read from each real listener without exposing a diagnostic endpoint
      And the ordinary launchers use no diagnostic main and exit after requested SIGTERM without forced cleanup
      And baseline observations do not approve numerical budgets, native residuals or RX-01

    @REQ-RX-012 @runtime-baseline @partial
    Scenario: Admin bind failure retains evidence of the resources created before startup failed
      Given RX-00 runtime validation uses the Docker-built bootstrap artifact
      And the storage-engine profile has an Admin port occupied by the validation harness
      When the production application fails to bind its Admin listener
      Then the failed application reports its bind failure rather than a successful startup
      And the receipt distinguishes captured resources, close observations and forced process cleanup
      And no failed-start observation is generalized to universal partial-start drain

  Rule: Attribute the retained Ratis executor references without repairing or masking them
    This is a diagnostic characterization of the packaged ratis-thirdparty-misc 1.0.11 TLS handler,
    not a requirement to preserve its missing release or a certificate for all cluster lifecycle paths.
    A future correction must replace this characterization with the desired balanced-release contract.
    Read-only snapshots identify the actual SharedResourceHolder entry and its executor by object identity;
    they never acquire or return a pool reference, change its count, call shutdown or force garbage collection.
    Server and holder locks are sampled separately, not nested or treated as an atomic global snapshot.
    In a real A/B/C cluster, B's configured control certificate authenticates four new TLS connections to
    A's control listener, with ALPN h2. The temporary CA includes critical CA and certificate-signing
    key-usage extensions; the diagnostic client keeps certificate, hostname and strict X509 verification
    enabled. The deployment secret generator and production TLS settings are not modified.
    No Ratis command or data-plane operation is sent on those connections.
    Before each connection and after its transport closes, repeated stable samples distinguish the
    diagnostic connection from live peer transports and server/negotiator ownership. Noise fails the
    characterization rather than being silently subtracted or accepted as the expected reference delta.
    After all listeners close, observations at context-close return and after 2 and 10 seconds distinguish
    server termination, cleared server callback fields, positive holder references and a live executor.
    Observation delays are not new production drain deadlines. Java references retained by the observer
    are not SharedResourceHolder borrows; the test does not claim heap/native growth or universal leak proof.

    @REQ-RX-014 @ratis-ownership @diagnostic-characterization @partial
    Scenario: Disconnected control TLS sessions retain distinct borrows of the actual shared Ratis executor
      Given RX-00 runtime validation uses the Docker-built bootstrap artifact
      And profile "storage-engine,cluster" runs in "3" isolated JVMs beneath "target/rx00-runtime-resources"
      When 4 peer-authenticated control TLS sessions complete and disconnect from node "A" without a Ratis command
      Then bucket "rx00-resource-baseline" contains the exact 8192-byte object "fixtures/resources-8k.bin"
      And Admin health is read from each real listener without exposing a diagnostic endpoint
      And server callbacks and TLS negotiators identify the same actual Ratis shared executor
      And each disconnected diagnostic session leaves one additional holder reference after its transport closes
      And every node still reads the exact S3 object after the diagnostic sessions
      And terminated Ratis listeners and positive unreleased executor references remain distinct at close and after 2 and 10 seconds
      And ownership observation neither mutates the pool nor leaves a validation process running
      And baseline observations do not approve numerical budgets, native residuals or RX-01
