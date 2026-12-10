# ADR 0111 — Use the Spring Boot graceful-shutdown race correction

## Status

Proposed. This addresses a captured listener-shutdown failure; broader RX-00
resource ownership, in-flight request drain and production shutdown acceptance
remain partial.

## Context

A JDK 21 full-reactor run stopped making progress while closing a real S3 test
listener. The watchdog thread dump shows the main thread sleeping in Spring Boot
4.0.0 `GracefulShutdown.abort`, reached from `NettyWebServer.stop` during a
Cucumber context close. The preceding log reports graceful shutdown completed,
and the dump contains no `netty-shutdown` thread. The run did not complete.

The 4.0.0 upstream source reads a non-null shutdown thread and waits while the
shared `shuttingDown` flag is false; the shutdown thread sets that flag false
again when it finishes. Thus a close that completes between the read and the
wait can leave `abort` waiting forever. The observed stack and log are consistent
with that race, although the dump does not capture the prior interleaving or heap
state. The 4.0.9 upstream implementation instead holds a per-shutdown state whose
started flag is not reset; completion clears the published state before invoking
the callback. Source artifacts and hashes are recorded in `docs/test-report.md`.

## Decision

Upgrade the reactor's aligned Spring Boot dependency and plugin version from
4.0.0 to 4.0.9, including the alternate compile aggregator. Do not replace or
shadow Spring's shutdown implementation, disable graceful shutdown, or suppress
lifecycle tests. The upgrade changes the managed dependency set beyond Netty;
its compatibility requires the full reactor and packaging gates, not merely a
version or source inspection. Under the upgraded managed codecs, the existing
multipart malformed-XML and missing-part scenarios failed: the structured XML
encoder claimed raw `String` bodies. The production XML encoder and decoder now
decline `String` so WebFlux's text codecs preserve literal bodies; structured
XML record support remains required by `REQ-XML-CODEC-001`. This is transport
semantics, not an alternate multipart parser or a framework compatibility shim.

Shared Ability `REQ-RX-SHUTDOWN-001` starts eight real security-disabled S3
listeners sequentially in an isolated Java 21 process, serves ListBuckets and
closes each context, with a 90-second external process deadline. A baseline on
4.0.0 also passed, so this finite probe is not a deterministic reproduction of
the race. The original timed-out reactor and watchdog dump are the failure
evidence; subsequent passing runs do not independently prove every interleaving
or resource is safe. In-flight requests, active uploads, other server profiles,
cluster lifecycle, and production process termination require separate evidence.

## Consequences

The captured framework version's known unsafe shared-flag pattern is replaced
by the upstream per-shutdown-state implementation without introducing a local
compatibility shim. The change does not close RX-00, establish bounded native
resource drain, explain the separate cluster teardown hang or pooled-buffer
retention, or establish a clean-source, hosted-CI or production acceptance.
