@spec @reactive-execution @quality-evidence @non-functional-requirement @observability @contract-validation
Ability: Review every execution boundary before reactive remediation
  Maintainers need a reproducible method and caller inventory before changing execution topology.
  RX-00 is an inventory and execution-contract gate, not proof that production is non-blocking.
  The existing file ledger remains a planning input; this shared Ability owns the evidence contract.
  A proposed or design-approved envelope is not an enforced production limit or an approved native-I/O residual.
  Explicit user approval can settle architecture choices without waiving source review or runtime evidence.
  Static syntax cannot resolve polymorphic dispatch, Spring wiring, library defaults or runtime threads.
  Such uncertainty must stay visible rather than being labelled unreachable, pure or validated.

  Rule: Inventory covers source scopes rather than only matching lines

    @REQ-RX-001 @implemented-and-validated
    Scenario: A source-bound inventory includes the full reactor and every original review candidate
      Given validation mode "Java 21 AST and inventory contract validation" is selected for RX-00
      When the execution inventory is generated from the current production sources
      Then every production Java file has a content SHA-256 and an inventory entry
      And all 125 original candidate paths and all file-ledger anchors have review ownership
      And constructors, field initializers, methods and nested callbacks retain distinct source scopes
      And every scope records its enclosing type, signature, source span, outbound calls and possible inbound callers
      And call candidates are labelled syntactic rather than resolved runtime dispatch
      And no runtime remediation or native residual is declared validated by inventory generation

    @REQ-RX-002 @implemented-and-validated
    Scenario: Callback waits and native calls remain attributable without treating string joining as waiting
      Given validation mode "Java 21 AST and inventory contract validation" is selected for RX-00
      And a disposable source fixture contains a constructor, a file initializer, an overloaded method, a lambda and an anonymous callback
      When the execution inventory is generated from the disposable fixture
      Then the file initializer and callback native calls belong to their own source scopes
      And each overloaded method has a distinct inventory identity
      And the callback retains the enclosing subscription operator as syntax evidence
      And "String.join" is recorded as computation and "Thread.sleep" as a wait candidate
      And an unresolved collaborator call is retained without inventing a resolved target

  Rule: Missing evidence cannot silently close an execution contract

    @REQ-RX-003 @implemented-and-validated
    Scenario: Finite design envelopes and existing defaults have separate evidence and approval states
      Given validation mode "Java 21 AST and inventory contract validation" is selected for RX-00
      When the execution inventory is generated from the current production sources
      Then every file-ledger anchor names a source-evidenced budget or a blocking budget decision
      And each design envelope bounds active work, pending work, retained bytes, input bytes, page records, deadline, retry attempts, retry age and shutdown drain
      And each envelope states admission, rejection, cancellation, terminal-cleanup reservation and its review owner
      And the observed shared AIO defaults remain 16 workers and 256 queued tasks
      And the observed reader defaults remain 4 workers and 128 queued tasks
      And library workers, reflection, inherited dispatch and profile selection remain explicit review obligations
      And unresolved technical reviews prevent the inventory from reporting RX-00 ready for implementation

    @REQ-RX-004 @implemented-and-validated
    Scenario: Repeatable reports detect source drift and reject incomplete budget assignments
      Given validation mode "Java 21 AST and inventory contract validation" is selected for RX-00
      And a disposable source fixture contains a constructor, a file initializer, an overloaded method, a lambda and an anonymous callback
      When the same fixture is inventoried twice without a source change
      Then both machine-readable inventories are byte-identical
      When a native call is added to the disposable fixture
      Then the source digest and the attributed call inventory change
      When an execution envelope has an omitted byte bound or a negative queue limit
      Then contract validation fails with the exact missing or invalid budget dimension
      And no success report is emitted for that invalid contract

  Rule: Reviewed contexts are source-bound evidence rather than automatically resolved dispatch

    @REQ-RX-005 @implemented-and-validated
    Scenario: Manual execution reviews distinguish selected composition from syntax candidates
      Given validation mode "Java 21 AST and inventory contract validation" is selected for RX-00
      When the execution inventory is generated from the current production sources
      Then each manual boundary review binds exact AST scopes to checked source SHA-256 identities
      And each review records callers, profile selection, trigger, provider, disposition and budget decisions
      And each review covers assembly, subscription, onNext, success, empty, error, cancellation, retry and lifecycle termination
      And the multipart cluster review separates logical reference retirement from order-66 physical artifact deletion
      And the signed expiry review records V2 policy and activity revalidation with frozen historical V1 semantics
      And manually reviewed scopes remain separate from runtime-validated or approved native residuals

    @REQ-RX-006 @implemented-and-validated
    Scenario Outline: Stale or incomplete manual review evidence fails closed
      Given validation mode "Java 21 AST and inventory contract validation" is selected for RX-00
      And a copy of the reviewed-boundary catalog has "<defect>" in review "RXB-EXPIRY"
      When the execution inventory is generated with that altered review catalog
      Then generation fails identifying review "RXB-EXPIRY" and "<diagnostic>"
      And no reviewed inventory success is emitted

      Examples:
        | defect                     | diagnostic                    |
        | changed source digest      | stale source identity         |
        | nonexistent scope          | unknown scope                 |
        | omitted cancellation path  | missing terminal cancellation |
        | missing budget decision    | missing budget_refs           |

  Rule: Source defaults and capacity arithmetic cannot masquerade as retained-memory bounds
    Numeric observations must bind a reviewable integer expression in a unique cited source literal,
    with explicit identity or Duration unit conversion. This is checked source-text provenance,
    not Java constant/type resolution or proof that every declared field is enforced.
    Multiplying request count by an input ceiling describes an admission allowance, not measured heap,
    simultaneous retention, shared executor bytes, encryption copies or actual effect termination.
    A request-allowance product must combine request slots with bytes; an equal worker count cannot
    silently substitute for request admission.

    @REQ-RX-007 @implemented-and-validated
    Scenario: Request allowance arithmetic retains its source provenance and missing byte contracts
      Given validation mode "Java 21 AST and inventory contract validation" is selected for RX-00
      When the execution inventory is generated from the current production sources
      Then every observed numeric default binds a checked source expression and explicit unit conversion
      And 16 requests with a 268435456-byte PUT ceiling yield a 4294967296-byte configured input allowance
      And 16 requests with a 67108864-byte part ceiling yield a 1073741824-byte configured input allowance
      And both calculations remain configuration arithmetic rather than runtime or heap bounds
      And the request, replay, encryption, audit and AIO source reviews retain separate byte and terminal obligations
      And the 1024-entry audit queue does not borrow the integrity observer's 65536-byte record buffer as an append limit
      And signed challenges distinguish UTF-16 text limits from bytes and post-allocation attestation bounds

    @REQ-RX-008 @implemented-and-validated
    Scenario Outline: Unsupported numeric provenance and misleading sizing claims fail closed
      Given validation mode "Java 21 AST and inventory contract validation" is selected for RX-00
      And a copy of the execution contract catalog has sizing defect "<defect>"
      When that sizing catalog is validated against the current production source
      Then sizing validation fails with "<diagnostic>" and emits no success

      Examples:
        | defect                        | diagnostic                                      |
        | changed observed request cap  | OBS-S3.active: observed value mismatch           |
        | missing numeric binding       | OBS-S3.active: missing numeric binding          |
        | unsupported source expression | OBS-S3.active: unsupported integer expression   |
        | wrong duration conversion     | OBS-S3.deadline_ms: unsupported duration binding |
        | discarded duration conversion | OBS-S3.deadline_ms: unsupported duration binding |
        | incorrect PUT product         | CALC-S3-PUT: calculation mismatch               |
        | unknown part factor           | CALC-S3-PART: unknown observed factor           |
        | promoted heap bound            | CALC-S3-PUT: not a runtime bound                 |
        | executor instead of request cap | CALC-S3-PUT: incompatible factor units          |

  Rule: Explicit architecture approval settles only the decisions and numerical envelope actually agreed
    The user approved ADR 0105, ADR 0106 and PROP-EXPIRY as design contracts after being told that
    remaining caller, profile, terminal and budget reviews still prevent RX-00 closure.
    Approval is a reviewable repository record, not a cryptographic authentication of a conversation.
    Source and content guards detect stale reuse; editing the record itself still requires human review.
    No accepted policy approves an individual native call site, validates runtime or starts RX-01.

    @REQ-RX-009 @implemented-and-validated
    Scenario: A checked design approval resolves policy and scope without manufacturing execution evidence
      Given validation mode "Java 21 AST and inventory contract validation" is selected for RX-00
      When the execution inventory is generated from the current production sources
      Then approval "RXA-001" binds ADR 0105, ADR 0106 and the exact PROP-EXPIRY envelope
      And decisions "RXD-001,RXD-003,RXD-004" are accepted as design while "RXD-002,RXD-005,RXD-006" remain open
      And approved expiry keeps 64 examined records, 65536 encoded bytes and 4194304 retained bytes
      And neither approval nor source-review counts authorize RX-01, runtime validation or individual native residuals
      And the closure report names unresolved decisions and distinguishes missing scope reviews from missing file ownership

    @REQ-RX-010 @implemented-and-validated
    Scenario Outline: An approval cannot be silently widened or reused after its design inputs change
      Given validation mode "Java 21 AST and inventory contract validation" is selected for RX-00
      And copies of the execution contract and design approval have approval defect "<defect>"
      When those copied design inputs are validated against the current production source
      Then approval validation fails with "<diagnostic>" and emits no success

      Examples:
        | defect                         | diagnostic                                        |
        | changed encoded reply ceiling  | PROP-EXPIRY: stale approved envelope               |
        | missing approval reference     | PROP-EXPIRY: missing design approval reference     |
        | accepted an unreviewed decision | RXD-006: decision was not approved                 |
        | altered accepted decision      | RXD-004: stale approved decision                   |
        | promoted runtime validation    | design approval cannot validate runtime           |
        | blanket native approval        | design approval cannot approve native call sites  |
        | authorized RX-01               | design approval does not authorize RX-01          |
        | stale ADR identity             | stale approved ADR                                |
        | omitted ADR identity           | missing approved ADR identity                     |
