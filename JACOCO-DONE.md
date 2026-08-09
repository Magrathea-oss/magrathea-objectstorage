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

The current Java 21 clean-source run at revision `bb1ee92f7514b7867dc8a351075f2950f2f32117`
passes all 19 reactor projects in 32:00. Its 161 XML reports contain 8,309 discovered /
1,452 executed / 6,857 skipped tests with zero reported failures or errors. Aggregate totals are:

- instructions: 75.81%;
- branches: 57.17%;
- lines: 73.89%;
- complexity: 55.00%;
- methods: 73.32%; and
- classes: 88.58%.

The combined reactor log emitted one intermittent Netty receive-buffer `ResourceLeakDetector`
diagnostic during application-context restart. The same allocation-only diagnostic predates
ADR 0069, and three focused paranoid-leak reruns of the observed EP-2 runner passed without a
diagnostic. This run is therefore not evidence that every HTTP lifecycle is leak-free; the
intermittent diagnostic remains a tracked lifecycle risk despite Maven/test success.

The report is threshold-free and must not be interpreted as a production-readiness claim. Coverage integrity, semantic Cucumber requirements, packaged acceptance, and security evidence remain separate gates.

`HANDOFF-JACOCO.md` was removed after completion because it described pending work that no longer existed.
