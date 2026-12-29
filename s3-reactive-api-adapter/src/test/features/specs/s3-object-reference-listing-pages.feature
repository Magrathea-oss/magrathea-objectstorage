@spec @non-functional-requirement @streaming @implemented-and-validated
Ability: The storage-engine current-reference index supplies bounded ListObjectsV2 page candidates
  Maintainers need an ordered index range for S3 prefix and continuation queries so a small page does not require building a second all-bucket object list.
  This Ability covers the single-node filesystem reference index; it does not certify cluster dispatch, process-wide memory, or packaged runtime behavior.

  Rule: Prefix and exclusive continuation bounds select one ordered candidate page

    @SPEC-S3-LIST-001 @implemented-and-validated
    Scenario: A prefix page returns its ordered candidates and one lookahead without crossing bucket or cursor boundaries
      Given validation mode "storage-engine reference-index Cucumber contract and filesystem inspection" is selected for the object-reference listing page
      And storage root "target/storage-engine-it/list-v2-reference-page" contains current references for bucket "page-index-bucket":
        | key                                  | size | etag        |
        | reports/2026/01.csv                 | 11   | etag-01     |
        | reports/2026/02.csv                 | 12   | etag-02     |
        | reports/2026/03.csv                 | 13   | etag-03     |
        | reports/2026/04.csv                 | 14   | etag-04     |
        | reports/2026/05.csv                 | 15   | etag-05     |
        | reports/2026/.csv                  | 19   | etag-e000   |
        | reports/2026/𐀀.csv                  | 20   | etag-u10000 |
        | reports/2025/archive.csv             | 16   | etag-old    |
        | reports/20260/near-prefix.csv        | 17   | etag-near   |
        | .magrathea-internal/multipart/x/p-01 | 18   | etag-hidden |
      And bucket "other-page-index-bucket" has current reference "reports/2026/02.csv"
      When the current-reference index is queried for bucket "page-index-bucket" with prefix "reports/2026/", exclusive cursor "reports/2026/01.csv", reserved prefix ".magrathea-internal/", and candidate limit 3
      Then the candidate keys are in unsigned UTF-8 order:
        | reports/2026/02.csv |
        | reports/2026/03.csv |
        | reports/2026/04.csv |
      And the page contains no more than 3 candidates, including the lookahead reference
      And the index examines no more than 3 entries to produce the candidate page
      And the first 2 candidates are the emitted page and the third candidate is only its lookahead
      And no candidate is from another bucket, outside the requested prefix, at or before the cursor, or inside the reserved prefix
      When the index is queried again with exclusive cursor "reports/2026/03.csv" and candidate limit 3
      Then the candidate keys are in unsigned UTF-8 order:
        | reports/2026/04.csv |
        | reports/2026/05.csv |
        | reports/2026/.csv  |
      And the index examines no more than 3 entries to produce the candidate page
      And the resumed page contains no duplicate key from its preceding page
      When the index is queried again with exclusive cursor "reports/2026/05.csv" and candidate limit 3
      Then the candidate keys are in unsigned UTF-8 order:
        | reports/2026/.csv  |
        | reports/2026/𐀀.csv |
      And the index examines no more than 3 entries to produce the candidate page
      When the current-reference index is queried for bucket "page-index-bucket" with prefix "", exclusive cursor "", reserved prefix ".magrathea-internal/", and candidate limit 3
      Then the candidate keys are in unsigned UTF-8 order:
        | reports/2025/archive.csv |
        | reports/2026/01.csv      |
        | reports/2026/02.csv      |
      And the index examines no more than 4 entries to produce the candidate page
      And no candidate is from another bucket, outside the requested prefix, at or before the cursor, or inside the reserved prefix
