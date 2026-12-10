# ADR 0120: Require an object-tagging XML document and TagSet

- Status: Accepted

## Context

`PutObjectTagging` replaces an object's entire tag set. Treating an empty HTTP
body or a `Tagging` document without `TagSet` as an empty replacement silently
erases committed tags, although neither request supplies the required XML
structure. An explicitly present empty `TagSet` has different intent: it
requests clearing the tags.

## Decision

Reject an absent XML body or a decoded `Tagging` command without `TagSet` with
S3 error `MalformedXML` before updating the object. Continue accepting a
present empty `TagSet` as an empty replacement. The object bytes and previous
tags remain unchanged on the rejected requests.

## Consequences and scope

The raw malformed requests are exercised through WebTestClient; the modeled
AWS CLI command does not expose an arbitrary raw XML request body. Both
WebTestClient and AWS CLI exercise the explicit empty-set workflow against the
storage-engine profile. This decision does not establish full XML schema or
root-element validation, concurrency safety, restart or multi-node parity, or
live AWS conformance. The new requirements remain partial.
