# JaCoCo migration — completed

Status: completed and regression-validated.

## Result

- The root `coverage` profile uses JaCoCo 0.8.13 `prepare-agent` for every reactor test JVM.
- `coverage-report` is the final reactor module and produces the sole aggregate report at `target/site/jacoco-aggregate/`.
- `scripts/generate-coverage-summary.py` produces fail-closed machine-readable evidence at `target/site/quality-evidence/summary.json` and rejects production/test FQCN shadows.
- The optional `legacy-clover` profile preserves historical Clover compatibility but is not the canonical coverage path.
- Documentation packaging consumes JaCoCo output; no Clover report is treated as current evidence.

## Canonical command

```bash
JAVA_HOME=/usr/lib/jvm/java-21-openjdk \
  mvn -B -Pcoverage clean verify --no-transfer-progress
```

The current Java 21 clean run at revision `10a59a11e5d742bddbb32ab178a7eee2f578671c`
passes all 19 reactor projects in 32:32. Its 158 XML reports contain 8,286 discovered /
1,441 executed / 6,845 skipped tests with zero failures or errors. Aggregate totals are:

- instructions: 75.78%;
- branches: 57.18%;
- lines: 73.86%;
- complexity: 54.93%;
- methods: 73.23%; and
- classes: 88.58%.

The report is threshold-free and must not be interpreted as a production-readiness claim. Coverage integrity, semantic Cucumber requirements, packaged acceptance, and security evidence remain separate gates.

`HANDOFF-JACOCO.md` was removed after completion because it described pending work that no longer existed.
