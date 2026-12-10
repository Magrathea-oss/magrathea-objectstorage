# ADR 0119 — CopyObject tagging directives

## Status

Proposed. CopyObject tagging remains `@partial`.

## Context

CopyObject created a destination without the source object's tags even when the
tagging directive was omitted or set to `COPY`. The single-node storage-engine
repository also discarded tags supplied on an object being saved with content.
A client could receive a successful copy while the destination lost its intended
tags. `REPLACE` and invalid directives were previously ignored as well.

## Decision

A CopyObject with omitted or explicit `COPY` tagging directive carries the source
tag map into the destination object. The storage-engine repository retains the
supplied tag map when composing the same committed object reference as the copied
bytes and ETag. An untagged source clears the replaced destination's old tags.

`REPLACE` uses the URL-encoded `x-amz-tagging` header as the complete destination
tag set; an absent or blank header selects an empty set. Inline tags for both
`PutObject` and CopyObject REPLACE use one parser that rejects malformed pairs,
empty or duplicate decoded keys, malformed percent escapes, invalid UTF-8 in
percent-encoded octets, and tag sets exceeding the domain count or character
limits. Invalid tags return HTTP 400 `InvalidTag`
before writing. Other directive values return HTTP 400 `InvalidArgument` before
writing. These checks may precede source or destination existence checks. Existing
unsupported copy-source conditions remain fail-closed under ADR 0117.

Shared `REQ-S3-COPY-TAGGING-001/002/003/004/005/006` exercise the default and
explicit `COPY`, untagged source, valid and empty `REPLACE`, invalid tags and
invalid directive workflows through WebTestClient and AWS CLI on both the
single-node storage-engine profile and the in-memory S3 test fixture. Shared
restart scenarios check default and replacement tags after Spring context
restart and graceful replacement of a single-node JVM. `REQ-S3-006-INLINE-VALIDATION-001`
checks invalid PutObject inline tags and preservation of existing data.

## Consequences

Default and explicit COPY no longer silently lose source tags on the selected
storage-engine backend. REPLACE now applies the submitted set instead of the
previous temporary 501 fallback; invalid tagging inputs that were ignored or
produced an internal error now receive a client error. This does not establish
all tagging syntax or unescaped-header Unicode validation, concurrent source mutation, atomic
source-version binding, standalone production in-memory persistence, abrupt
crashes or power loss, distributed consistency, or full CopyObject compatibility.
The shared requirements remain partial.
