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

The current validated run passes all 19 reactor projects. Its aggregate totals are:

- instructions: 75.79%;
- branches: 57.15%;
- lines: 73.81%;
- complexity: 54.93%;
- methods: 73.25%; and
- classes: 88.44%.

The report is threshold-free and must not be interpreted as a production-readiness claim. Coverage integrity, semantic Cucumber requirements, packaged acceptance, and security evidence remain separate gates.

`HANDOFF-JACOCO.md` was removed after completion because it described pending work that no longer existed.
