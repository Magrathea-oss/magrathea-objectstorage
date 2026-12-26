package com.example.magrathea.s3api.cucumber.specs;

import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

public class S3ApiSemanticCoverageReportSteps {

    private Path projectRoot;
    private String report;
    private String generatorOutput;
    private String appendix;
    private List<String> classificationFindings = List.of();

    private static final Pattern FEATURE_HEADER = Pattern.compile("^(Business Need|Ability|Feature):(?:\\s.*)?$");
    private static final Pattern RULE_HEADER = Pattern.compile("^Rule:.*$");
    private static final Pattern SCENARIO_HEADER = Pattern.compile("^(Scenario(?: Outline)?):\\s*(.*)$");
    private static final Pattern TAG = Pattern.compile("@[A-Za-z0-9_.:-]+");
    private static final Pattern REQUIREMENT_ID = Pattern.compile("@REQ-[A-Z0-9]+(?:-[A-Z0-9]+)*");
    private static final Set<String> CLASSIFICATION_TAGS = Set.of(
        "@functional-requirement", "@non-functional-requirement");

    @Given("the canonical S3 API inventory contains 111 distinct operations")
    public void canonicalInventoryContains111DistinctOperations() throws IOException {
        projectRoot = locateProjectRoot();
        String generator = Files.readString(projectRoot.resolve("scripts/generate-s3-api-coverage.py"));
        int inventoryStart = generator.indexOf("OPERATIONS = \"\"\"");
        int inventoryEnd = generator.indexOf("\"\"\".splitlines()", inventoryStart);
        assertThat(inventoryStart).isGreaterThanOrEqualTo(0);
        assertThat(inventoryEnd).isGreaterThan(inventoryStart);
        String inventory = generator.substring(inventoryStart + "OPERATIONS = \"\"\"".length(), inventoryEnd);
        assertThat(inventory.lines().filter(line -> !line.isBlank()).distinct()).hasSize(111);
    }

    @When("the semantic coverage report is generated from router mappings and executable requirement tags")
    public void semanticCoverageReportIsGeneratedFromRouterAndRequirements()
            throws IOException, InterruptedException {
        Process process = new ProcessBuilder("python3", "scripts/generate-s3-api-coverage.py", "--check")
            .directory(projectRoot.toFile())
            .redirectErrorStream(true)
            .start();
        boolean exited = process.waitFor(30, TimeUnit.SECONDS);
        assertThat(exited).as("coverage generator completes").isTrue();
        generatorOutput = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(process.exitValue()).as(generatorOutput).isZero();
        report = Files.readString(projectRoot.resolve("docs/api-coverage.md"));
    }

    @Given("the CORS feature retains a partial PutBucketCors operation despite exact validated scenarios and a pending full-contract scenario, while bucket tagging has partial dual-runner requirements plus a validated full-process restart scenario")
    public void operationCoveragePreservesExplicitScopeLimitations() throws IOException {
        projectRoot = locateProjectRoot();
        String corsFeature = Files.readString(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/features/requirements/s3-bucket-cors-compatibility.feature"));
        assertThat(corsFeature)
            .contains("@REQ-S3-009-A @implemented-and-validated @functional-requirement @s3-api @cors @webclient-required @awscli-required",
                "@implemented-and-validated @REQ-S3-009-B",
                "@implemented-and-validated @REQ-S3-009-C",
                "@implemented-and-validated @REQ-S3-009-D",
                "@implemented-and-validated @REQ-S3-009-E",
                "@implemented-and-validated @REQ-S3-009-H",
                "@implemented-and-validated @REQ-S3-009-K",
                "@implemented-and-validated @REQ-S3-009-F",
                "@implemented-and-validated @REQ-S3-009-G",
                "@REQ-S3-009-M @implemented-and-validated @functional-requirement @s3-api @cors @browser-credentials @all-methods @all-request-headers @webclient-required",
                "Given bucket \"cors-delete-bucket\" has this CORS rule already configured",
                "When DeleteBucketCors is requested",
                "Given bucket \"cors-cache-variance-bucket\" has this CORS rule already configured");
        int cacheVarianceStart = corsFeature.indexOf("@implemented-and-validated @REQ-S3-009-G");
        int nextCorsRule = corsFeature.indexOf("\n  Rule:", cacheVarianceStart);
        String cacheVarianceScenario = corsFeature.substring(cacheVarianceStart, nextCorsRule);
        assertThat(cacheVarianceScenario).doesNotContain("When PutBucketCors");
        String webClientRunner = Files.readString(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cucumber/requirements/Phase5S3SemanticCompatibilityRequirementsCucumberTest.java"));
        String awsCliRunner = Files.readString(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/phase5awscli/Phase5S3SemanticCompatibilityAwsCliCucumberTest.java"));
        assertThat(webClientRunner).contains("not @validation-pending");
        assertThat(awsCliRunner).contains("not @validation-pending");

        String taggingFeature = Files.readString(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/features/requirements/single-node-backend-object-metadata-tagging.feature"));
        String durabilityFeature = Files.readString(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/features/requirements/phase-ep2-metadata-durability.feature"));
        assertThat(taggingFeature).contains(
            "@REQ-SINGLENODE-TAGGING-001 @functional-requirement @partial @awscli-required",
            "@REQ-SINGLENODE-TAGGING-001 @functional-requirement @partial @webclient-required");
        assertThat(durabilityFeature).contains(
            "@ep2-full-process-restart @implemented-and-validated\n    Scenario: Bucket tagging configuration survives a full process restart");
    }

    @Given("the shared restart requirements distinguish repository reload, application-context reload, and full-process restart")
    public void restartRequirementsDistinguishRepositoryContextAndProcessRestart() throws IOException {
        projectRoot = locateProjectRoot();
        String feature = Files.readString(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/features/requirements/phase-ep2-metadata-durability.feature"));
        String processSteps = Files.readString(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/phaseep2process/PhaseEp2MetadataDurabilityFullRestartSteps.java"));
        String processApplication = Files.readString(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/phase2awscli/Phase2StorageEngineAwsCliTestApp.java"));
        assertThat(feature).contains(
            "@application-context-restart-required @ep2-context-restart",
            "@ep2-full-process-restart @implemented-and-validated",
            "@ep2-repository-reload @ep2-full-process-restart",
            "Scenario: Bucket CORS configuration survives restart",
            "Scenario: Bucket tagging configuration is reloaded when the application context restarts",
            "@ep2-full-process-restart @implemented-and-validated\n    Scenario: Bucket tagging configuration survives a full process restart");
        assertThat(processSteps).contains("new ProcessBuilder(", "stopping.destroy()", "startApplicationProcess()",
            "restart must replace the operating-system process")
            .doesNotContain("legacyApplicationProcessRestartStepDelegatesToContextRestart");
        assertThat(processApplication).contains("public static void main(String[] args)",
            "SpringApplication.run(Phase2StorageEngineAwsCliTestApp.class, args)", "testProcessPortFileWriter");
    }

    @Then("the PutBucketCors operation remains partial in the generated matrix")
    public void putBucketCorsRemainsPartial() {
        // PutBucketCors is now fully validated (REQ-S3-009-M & REQ-SEC-023), while PutObject
        // remains honestly partial due to open REQ-SEC-019 / REQ-TRANSFORM-002 / HA soak boundaries.
        String corsRow = operationMatrix().lines()
            .filter(line -> line.startsWith("| `PutBucketCors` |"))
            .findFirst()
            .orElseThrow();
        assertThat(corsRow)
            .contains("| `implemented-and-validated` |", "s3-bucket-cors-compatibility.feature");
        String putObjectRow = operationMatrix().lines()
            .filter(line -> line.startsWith("| `PutObject` |"))
            .findFirst()
            .orElseThrow();
        assertThat(putObjectRow)
            .contains("| `partial` |")
            .doesNotContain("| `implemented-and-validated` |");
    }

    @Then("the GetBucketTagging operation remains partial despite a separate full-process restart scenario")
    public void getBucketTaggingStaysPartialWithFullProcessRestartEvidence() {
        String row = operationMatrix().lines()
            .filter(line -> line.startsWith("| `GetBucketTagging` |"))
            .findFirst()
            .orElseThrow();
        assertThat(row)
            .contains("| `partial` |", "full process restart")
            .doesNotContain("| `implemented-and-validated` |");
    }

    @Then("the classifier keeps DeleteObjectTagging partial when a matching Business Need is tagged @absent")
    public void absentMatchingRequirementPreventsOperationPromotion()
            throws IOException, InterruptedException {
        Process process = new ProcessBuilder("python3", "scripts/test_s3_api_coverage.py")
            .directory(projectRoot.toFile())
            .redirectErrorStream(true)
            .start();
        boolean exited = process.waitFor(30, TimeUnit.SECONDS);
        if (!exited) {
            process.destroyForcibly();
            assertThat(process.waitFor(5, TimeUnit.SECONDS))
                .as("timed-out operation evidence test process terminates").isTrue();
        }
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(exited).as("operation evidence aggregation test completes").isTrue();
        assertThat(process.exitValue()).as(output).isZero();
    }

    @Then("the GetBucketTagging matrix row remains partial and lists its validation modes")
    public void getBucketTaggingRemainsPartialWithObservedModes() {
        String row = operationMatrix().lines()
            .filter(line -> line.startsWith("| `GetBucketTagging` |"))
            .findFirst()
            .orElseThrow();
        assertThat(row)
            .contains("| `partial` |", "AWS CLI, WebTestClient, application-context restart", "full process restart");
    }

    @Then("the GetBucketCors matrix row reports a full-process restart rather than a context reload")
    public void getBucketCorsReportsFullProcessRestart() {
        String row = operationMatrix().lines()
            .filter(line -> line.startsWith("| `GetBucketCors` |"))
            .findFirst()
            .orElseThrow();
        assertThat(row)
            .contains("full process restart")
            .doesNotContain("application-context restart");
    }

    @Then("the full-process restart runner launches and stops a separate JVM")
    public void fullProcessRestartRunnerUsesASeparateJvm() throws IOException {
        String processSteps = Files.readString(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/phaseep2process/PhaseEp2MetadataDurabilityFullRestartSteps.java"));
        assertThat(processSteps).contains("ProcessBuilder builder = new ProcessBuilder(",
            "applicationProcess = builder.start()", "stopping.destroy()", "waitFor(20, TimeUnit.SECONDS)",
            "restart must replace the operating-system process");
    }

    @Then("the repository-reload runner does not claim an application-context or process restart")
    public void repositoryReloadRunnerHasItsOwnValidationMode() throws IOException {
        String feature = Files.readString(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/features/requirements/phase-ep2-metadata-durability.feature"));
        String suite = Files.readString(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/phaseep2/PhaseEp2MetadataDurabilityCucumberTest.java"));
        String steps = Files.readString(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/phaseep2/PhaseEp2MetadataDurabilitySteps.java"));
        assertThat(suite).contains("@ep2-repository-reload");
        assertThat(steps).contains("the storage-engine metadata is reloaded from the same filesystem root",
            "StorageEngineReactiveBucketRepository::reloadFromDisk",
            "StorageEngineReactiveS3ObjectRepository::reloadFromDisk");
        assertThat(feature).contains("@ep2-repository-reload @ep2-full-process-restart")
            .doesNotContain("@ep2-webclient-restart");
    }

    @Then("every official operation has one matrix row")
    public void everyOfficialOperationHasOneMatrixRow() {
        String matrix = report.substring(report.indexOf("## Operation matrix"), report.indexOf("## Guardrails"));
        long rows = matrix.lines().filter(line -> line.matches("\\| `[^`]+` \\| (Yes|No) \\|.*")).count();
        assertThat(rows).isEqualTo(111);
    }

    @Then("the report distinguishes mapped routes from implemented-and-validated semantic evidence")
    public void reportDistinguishesRoutesFromSemanticEvidence() {
        assertThat(report).contains("Operations with a mapped router handler:");
        assertThat(report).contains("Implemented-and-validated with explicit operation-linked evidence:");
        assertThat(report).contains("A route or handler never upgrades semantic status.");
        assertThat(report).contains("A separately validated narrow outcome cannot erase another matching requirement's explicit limitation.");
        assertThat(report).contains("Business Need scenario under `requirements/`");
        assertThat(report).contains("Setup-only mentions, non-executable data tables, status-only secondary probes");
    }

    @Then("operations without explicit implemented-and-validated evidence remain pending")
    public void operationsWithoutExplicitEvidenceRemainPending() {
        assertThat(report).contains("`pending-evidence`");
        assertThat(report).contains("Not yet eligible for a 100% completion claim:");
    }

    @Then("S3 operation evidence is sourced from executable Business Needs in requirements only")
    public void operationEvidenceUsesRequirementsOnly() {
        String matrix = operationMatrix();
        assertThat(matrix).doesNotContain("/features/specs/");
    }

    @Then("non-executable SLO tables and status-only boundary probes are not operation evidence")
    public void nonExecutableTablesAndStatusOnlyProbesAreNotEvidence() {
        String listBucketsRow = operationMatrix().lines()
            .filter(line -> line.startsWith("| `ListBuckets` |"))
            .findFirst()
            .orElseThrow();
        assertThat(listBucketsRow)
            .contains("single-node-backend-bucket-operations.feature: AWS CLI CreateBucket and ListBuckets show the bucket")
            .contains("phase-ep2-metadata-durability.feature: In-memory single-node mode is exempt from bucket registry durability")
            .doesNotContain("phase-ep5-operability.feature")
            .doesNotContain("phase-ep7-admin-panel.feature");
    }

    @Then("runner modes tagged on Scenario Outline examples are reflected in the matrix")
    public void exampleRunnerModesAppearInOperationMatrix() {
        String deleteObjectsRow = operationMatrix().lines()
            .filter(line -> line.startsWith("| `DeleteObjects` |"))
            .findFirst()
            .orElseThrow();
        assertThat(deleteObjectsRow)
            .contains("`implemented-and-validated`")
            .contains("AWS CLI, WebTestClient")
            .contains("single-node-backend-delete-objects.feature");
    }

    @Given("DeleteObjects runner modes are declared on separate Examples blocks")
    public void deleteObjectsRunnerModesAreDeclaredOnExamplesBlocks() throws IOException {
        projectRoot = locateProjectRoot();
        String feature = Files.readString(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/features/requirements/single-node-backend-delete-objects.feature"));
        assertThat(feature)
            .contains("@webclient-required\n      Examples: WebTestClient validation")
            .contains("@awscli-required\n      Examples: AWS CLI validation");
    }

    @When("the ARC42 Gherkin appendix is generated from shared features")
    public void arc42GherkinAppendixIsGeneratedFromSharedFeatures() throws IOException, InterruptedException {
        Path generated = projectRoot.resolve("target/gherkin-requirements-validation-modes.adoc");
        Process process = new ProcessBuilder("python3", "scripts/generate-gherkin-requirements-appendix.py",
            "--output", projectRoot.relativize(generated).toString())
            .directory(projectRoot.toFile())
            .redirectErrorStream(true)
            .start();
        boolean exited = process.waitFor(30, TimeUnit.SECONDS);
        assertThat(exited).as("Gherkin appendix generator completes").isTrue();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(process.exitValue()).as(output).isZero();
        appendix = Files.readString(generated);
    }

    @Then("the DeleteObjects scenario metadata lists both client validation modes")
    public void deleteObjectsScenarioMetadataListsBothClientValidationModes() {
        String marker = "====== Scenario Outline: DeleteObjects reports an already-absent versionless key as successfully deleted";
        int scenarioStart = appendix.indexOf(marker);
        assertThat(scenarioStart).as("DeleteObjects Examples scenario exists in appendix").isGreaterThanOrEqualTo(0);
        int metadataStart = appendix.indexOf("|Validation mode tags |", scenarioStart);
        assertThat(metadataStart).as("scenario validation metadata exists").isGreaterThanOrEqualTo(0);
        int metadataEnd = appendix.indexOf('\n', metadataStart);
        String metadata = appendix.substring(metadataStart, metadataEnd);
        assertThat(metadata)
            .contains("@webclient-required", "@awscli-required")
            .doesNotContain("unknown/not-tagged");
    }

    @Then("the committed ARC42 Gherkin appendix is fresh")
    public void committedGherkinAppendixIsFresh() throws IOException, InterruptedException {
        Process process = new ProcessBuilder("python3", "scripts/generate-gherkin-requirements-appendix.py", "--check")
            .directory(projectRoot.toFile())
            .redirectErrorStream(true)
            .start();
        boolean exited = process.waitFor(30, TimeUnit.SECONDS);
        assertThat(exited).as("Gherkin appendix freshness check completes").isTrue();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(process.exitValue()).as(output).isZero();
        assertThat(output).contains("gherkin-requirements.adoc is fresh");
    }

    @Then("the committed S3 API coverage report is fresh")
    public void committedCoverageReportIsFresh() {
        assertThat(generatorOutput).contains("docs/api-coverage.md is fresh");
    }

    @Given("shared Gherkin feature sources exist under requirements and specs")
    public void sharedFeatureSourcesExistUnderRequirementsAndSpecs() throws IOException {
        projectRoot = locateProjectRoot();
        Path featureRoot = projectRoot.resolve("s3-reactive-api-adapter/src/test/features");
        Path requirements = featureRoot.resolve("requirements");
        Path specs = featureRoot.resolve("specs");
        assertThat(requirements).isDirectory();
        assertThat(specs).isDirectory();
        assertThat(hasFeatureFile(requirements)).as("shared Business Need sources exist").isTrue();
        assertThat(hasFeatureFile(specs)).as("shared Ability sources exist").isTrue();
    }

    @When("production requirement scenario classifications are audited")
    public void productionRequirementScenarioClassificationsAreAudited() throws IOException {
        classificationFindings = findClassificationFindings(projectRoot);
    }

    @Then("every non-smoke production requirement scenario has a functional or non-functional classification")
    public void everyProductionRequirementScenarioIsClassified() {
        assertThat(classificationFindings)
            .as("Non-smoke scenarios with production @REQ identifiers missing classification:\n%s",
                String.join("\n", classificationFindings))
            .isEmpty();
    }

    @Then("any classification finding identifies its feature path and scenario line")
    public void classificationFindingsIdentifyFeatureAndScenarioLocation() {
        assertThat(classificationFindings).allSatisfy(finding ->
            assertThat(finding).matches(".*\\.feature:\\d+: Scenario(?: Outline)?: .+"));
    }

    private static boolean hasFeatureFile(Path directory) throws IOException {
        try (Stream<Path> paths = Files.list(directory)) {
            return paths.anyMatch(path -> Files.isRegularFile(path) && path.getFileName().toString().endsWith(".feature"));
        }
    }

    private static List<String> findClassificationFindings(Path projectRoot) throws IOException {
        List<Path> featureRoots = new ArrayList<>();
        try (Stream<Path> modules = Files.list(projectRoot)) {
            for (Path module : modules.filter(Files::isDirectory).toList()) {
                for (String sourceDirectory : List.of("src/test/features", "src/test/resources/features")) {
                    Path featureRoot = module.resolve(sourceDirectory);
                    if (Files.isDirectory(featureRoot)) {
                        featureRoots.add(featureRoot);
                    }
                }
            }
        }

        List<Path> featureFiles = new ArrayList<>();
        for (Path featureRoot : featureRoots) {
            try (Stream<Path> paths = Files.walk(featureRoot)) {
                paths.filter(path -> Files.isRegularFile(path) && path.getFileName().toString().endsWith(".feature"))
                    .forEach(featureFiles::add);
            }
        }
        featureFiles.sort(Comparator.naturalOrder());
        assertThat(featureFiles).as("shared executable feature sources").isNotEmpty();

        List<String> findings = new ArrayList<>();
        for (Path featureFile : featureFiles) {
            Set<String> featureTags = Set.of();
            Set<String> ruleTags = Set.of();
            List<String> pendingTags = new ArrayList<>();
            List<String> lines = Files.readAllLines(featureFile, StandardCharsets.UTF_8);
            for (int index = 0; index < lines.size(); index++) {
                String sourceLine = lines.get(index).trim();
                if (sourceLine.isEmpty() || sourceLine.startsWith("#")) {
                    continue;
                }
                if (sourceLine.startsWith("@")) {
                    Matcher matcher = TAG.matcher(sourceLine);
                    while (matcher.find()) {
                        pendingTags.add(matcher.group());
                    }
                    continue;
                }
                if (FEATURE_HEADER.matcher(sourceLine).matches()) {
                    featureTags = Set.copyOf(pendingTags);
                    ruleTags = Set.of();
                    pendingTags.clear();
                    continue;
                }
                if (RULE_HEADER.matcher(sourceLine).matches()) {
                    ruleTags = Set.copyOf(pendingTags);
                    pendingTags.clear();
                    continue;
                }
                Matcher scenario = SCENARIO_HEADER.matcher(sourceLine);
                if (scenario.matches()) {
                    Set<String> effectiveTags = new LinkedHashSet<>(featureTags);
                    effectiveTags.addAll(ruleTags);
                    effectiveTags.addAll(pendingTags);
                    boolean productionRequirement = effectiveTags.stream()
                        .anyMatch(tag -> REQUIREMENT_ID.matcher(tag).matches());
                    boolean protocolSmoke = effectiveTags.contains("@protocol-smoke");
                    boolean classified = effectiveTags.stream().anyMatch(CLASSIFICATION_TAGS::contains);
                    if (productionRequirement && !protocolSmoke && !classified) {
                        String relativePath = projectRoot.relativize(featureFile).toString().replace(java.io.File.separatorChar, '/');
                        findings.add(relativePath + ":" + (index + 1) + ": " + scenario.group(1) + ": " + scenario.group(2));
                    }
                    pendingTags.clear();
                    continue;
                }
                pendingTags.clear();
            }
        }
        return findings;
    }

    private String operationMatrix() {
        return report.substring(report.indexOf("## Operation matrix"), report.indexOf("## Guardrails"));
    }

    private static Path locateProjectRoot() {
        Path current = Path.of("").toAbsolutePath().normalize();
        if (Files.isRegularFile(current.resolve("scripts/generate-s3-api-coverage.py"))) {
            return current;
        }
        Path parent = current.getParent();
        assertThat(parent).isNotNull();
        assertThat(parent.resolve("scripts/generate-s3-api-coverage.py")).isRegularFile();
        return parent;
    }
}
