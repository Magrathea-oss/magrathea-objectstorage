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

The current Java 21 clean-source run at revision `7a0ce1ca2ed3628971f37e86fa24b34d4cdf32ed`
passes all 19 reactor projects in 32:44. Its 164 XML reports contain 8,332 discovered /
1,463 executed / 6,869 skipped tests with zero reported failures or errors. Aggregate totals are:

- instructions: 75.79%;
- branches: 57.14%;
- lines: 73.93%;
- complexity: 55.05%;
- methods: 73.41%; and
- classes: 88.57%.

The current combined reactor log emitted no Netty `ResourceLeakDetector` diagnostic. This clean
observation does not erase the earlier intermittent receive-buffer diagnostic and is not evidence
that every HTTP lifecycle is leak-free; that lifecycle signature remains a tracked risk.

The report is threshold-free and must not be interpreted as a production-readiness claim. Coverage integrity, semantic Cucumber requirements, packaged acceptance, and security evidence remain separate gates.

`HANDOFF-JACOCO.md` was removed after completion because it described pending work that no longer existed.
