package com.example.magrathea.s3api.cucumber.matchedminio;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import com.example.magrathea.s3api.cucumber.requirements.RequirementsTestApp;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** Pinned same-host Docker comparison used only by the explicit KA-6 profile. */
final class MatchedMinioComparisonValidation {
    static final String MODE = "matched-minio-comparison";
    static final String NO_RETIREMENT_MODE =
        "matched-minio-no-retirement-unique-key-unbounded-diagnostic";
    static final String PUT_ONLY_THREAD_MODE =
        "matched-minio-put-only-unique-key-unbounded-thread-diagnostic";
    static final String MINIO_DIGEST =
        "sha256:a1ea29fa28355559ef137d71fc570e508a214ec84ff8083e39bc5428980b015e";
    static final String MINIO_IMAGE = "quay.io/minio/minio@" + MINIO_DIGEST;
    static final String JAVA_DIGEST =
        "sha256:d2b9f8f12212cadcfdf889461531784e8fd097feade954d65b31ee7a71c473ec";
    static final String JAVA_IMAGE =
        "public.ecr.aws/docker/library/eclipse-temurin@" + JAVA_DIGEST;
    static final long MEMORY_BYTES = 768L * 1024 * 1024;
    static final int CPUS = 4;
    static final int PIDS = 512;
    /** Single source of truth so the runtime-policy probe cannot drift from the measured container. */
    static final List<String> CONSTRAINED_DOCKER_LIMITS = List.of(
        "--cpus", Integer.toString(CPUS),
        "--memory", Long.toString(MEMORY_BYTES),
        "--memory-swap", Long.toString(MEMORY_BYTES),
        "--pids-limit", Integer.toString(PIDS));
    static final List<String> CONSTRAINED_JVM_OPTIONS = List.of(
        "-Xms128m", "-Xmx512m", "-XX:ActiveProcessorCount=4");
    /** Non-secret MinIO environment; credential variables are never recorded in evidence. */
    static final List<String> MINIO_ENVIRONMENT = List.of(
        "MINIO_BROWSER=off",
        "MINIO_CI_CD=1",
        "MINIO_STORAGE_CLASS_STANDARD=EC:0",
        "MINIO_STORAGE_CLASS_RRS=EC:0");
    static final String DISCLAIMER = "This constrained profile is a bounded per-product "
        + "characterization; it is not a comparison and cannot establish statistical parity, "
        + "either product's natural footprint, saturation, cold-media behavior, production sizing, "
        + "or general competitive standing";
    static final String NO_RETIREMENT_DISCLAIMER = "One bounded create-only observation with unique "
        + "keys and post-phase logical cleanup; not statistical parity, product superiority, S3 "
        + "versioning, Object Lock, production sizing, or a general competitive claim";
    static final String PUT_ONLY_THREAD_DISCLAIMER = "One PUT-only create diagnostic with post-phase "
        + "JVM thread census and signed cleanup; thread dumps execute outside timed phases, and the "
        + "result is not statistical parity, product superiority, production sizing, or causal "
        + "thread-cost attribution";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static volatile Result cached;

    private MatchedMinioComparisonValidation() {
    }

    static synchronized Result result() throws Exception {
        if (cached == null) {
            cached = run();
        }
        return cached;
    }

    static synchronized Result runForProductOrder(String productOrder) throws Exception {
        String previous = System.getProperty("matched.product.order");
        try {
            System.setProperty("matched.product.order", productOrder);
            return run();
        } finally {
            if (previous == null) {
                System.clearProperty("matched.product.order");
            } else {
                System.setProperty("matched.product.order", previous);
            }
        }
    }

    private static Result run() throws Exception {
        require(command(List.of("git", "status", "--porcelain"), Duration.ofSeconds(10)).isBlank(),
            "matched comparison requires a clean source tree");
        require(command(List.of("docker", "info", "--format", "{{.ServerVersion}}"),
            Duration.ofSeconds(20)).trim().length() > 0, "Docker daemon unavailable");
        pullIfMissing(MINIO_IMAGE);
        pullIfMissing(JAVA_IMAGE);

        Path projectRoot = projectRoot();
        boolean retirementEnabled = false;
        boolean uniquePutKeys = Boolean.getBoolean("matched.unique-put-keys");
        boolean unboundedResources = Boolean.getBoolean("matched.unbounded-resources");
        boolean putOnly = Boolean.getBoolean("matched.put-only");
        boolean threadCensus = Boolean.getBoolean("matched.magrathea.thread-census");
        require(!unboundedResources || uniquePutKeys,
            "host-unrestricted comparison requires unique PUT keys");
        require(!putOnly || uniquePutKeys,
            "PUT-only diagnostic requires unique PUT keys");
        require(!threadCensus || putOnly,
            "Magrathea thread census is restricted to the PUT-only diagnostic");
        String mode = putOnly ? PUT_ONLY_THREAD_MODE
            : unboundedResources ? NO_RETIREMENT_MODE : MODE;
        String disclaimer = putOnly ? PUT_ONLY_THREAD_DISCLAIMER
            : unboundedResources ? NO_RETIREMENT_DISCLAIMER : DISCLAIMER;
        String requestedOrder = System.getProperty(
            "matched.product.order", "magrathea-first").trim().toLowerCase(Locale.ROOT);
        require(requestedOrder.equals("magrathea-first")
                || requestedOrder.equals("minio-first"),
            "matched.product.order must be magrathea-first or minio-first");
        String packetName = mode + "-" + requestedOrder;
        Path resultDirectory = projectRoot.resolve(
            "s3-reactive-api-adapter/target/ka6/results/" + packetName);
        Path runtimeRoot = projectRoot.resolve(
            "s3-reactive-api-adapter/target/ka6/runtime/" + packetName);
        recreate(resultDirectory);
        recreate(runtimeRoot);
        FileStore fileStore = Files.getFileStore(runtimeRoot);
        String revision = command(List.of("git", "rev-parse", "HEAD"),
            Duration.ofSeconds(10)).trim();
        String accessKey = "MATCHED" + randomHex(10).toUpperCase(Locale.ROOT);
        String secretKey = randomBase64(36);
        int uid = Integer.parseInt(command(List.of("id", "-u"), Duration.ofSeconds(5)).trim());
        int gid = Integer.parseInt(command(List.of("id", "-g"), Duration.ofSeconds(5)).trim());
        int port = availablePort();
        boolean minioFirst = requestedOrder.equals("minio-first");
        List<String> productOrder = minioFirst
            ? List.of("MINIO", "MAGRATHEA")
            : List.of("MAGRATHEA", "MINIO");

        ProductResult magrathea;
        ProductResult minio;
        boolean successful = false;
        try {
            Path magRoot = runtimeRoot.resolve("magrathea");
            Path minioRoot = runtimeRoot.resolve("minio");
            if (minioFirst) {
                minio = runMinio(resultDirectory, minioRoot, port,
                    uid, gid, accessKey, secretKey, uniquePutKeys, unboundedResources, putOnly);
                deleteRecursively(minioRoot);
                magrathea = runMagrathea(projectRoot, resultDirectory, magRoot, port,
                    uid, gid, accessKey, secretKey, retirementEnabled,
                    uniquePutKeys, unboundedResources, putOnly, threadCensus);
                deleteRecursively(magRoot);
            } else {
                magrathea = runMagrathea(projectRoot, resultDirectory, magRoot, port,
                    uid, gid, accessKey, secretKey, retirementEnabled,
                    uniquePutKeys, unboundedResources, putOnly, threadCensus);
                deleteRecursively(magRoot);
                minio = runMinio(resultDirectory, minioRoot, port,
                    uid, gid, accessKey, secretKey, uniquePutKeys, unboundedResources, putOnly);
                deleteRecursively(minioRoot);
            }

            require(!Files.exists(runtimeRoot.resolve("magrathea")),
                "Magrathea comparison root survived cleanup");
            require(!Files.exists(runtimeRoot.resolve("minio")),
                "MinIO comparison root survived cleanup");
            deleteRecursively(runtimeRoot);
            require(!Files.exists(runtimeRoot),
                "comparison runtime credentials or roots survived cleanup");

            Map<String, Object> runtimePolicy = new LinkedHashMap<>();
            runtimePolicy.put("declaredAs", unboundedResources
                ? "host-unrestricted comparison of record"
                : "bounded-behavior characterization profile; not a comparison condition");
            runtimePolicy.put("crossProductRatioPublishable", unboundedResources);
            runtimePolicy.put("magrathea", RuntimePolicyCapture.jvm(JAVA_IMAGE,
                unboundedResources ? List.of() : CONSTRAINED_DOCKER_LIMITS,
                unboundedResources ? List.of() : CONSTRAINED_JVM_OPTIONS));
            runtimePolicy.put("minio", RuntimePolicyCapture.go(MINIO_IMAGE, MINIO_ENVIRONMENT));
            runtimePolicy.put("hostMemory", RuntimePolicyCapture.hostMemory());
            HostInterference interference = captureHostInterference(
                resultDirectory, unboundedResources);
            Result result = new Result(resultDirectory, revision, mode, retirementEnabled,
                uniquePutKeys, unboundedResources, putOnly, threadCensus, disclaimer,
                productOrder, magrathea, minio, runtimePolicy, interference, true);
            writeEvidence(result, fileStore, accessKey, secretKey);
            successful = true;
            return result;
        } finally {
            removeContainer("magrathea-matched-performance");
            removeContainer("minio-matched-performance");
            if (!successful) {
                deleteRecursively(runtimeRoot);
            }
        }
    }

    private static ProductResult runMagrathea(
            Path projectRoot,
            Path resultDirectory,
            Path root,
            int port,
            int uid,
            int gid,
            String accessKey,
            String secretKey,
            boolean retirementEnabled,
            boolean uniquePutKeys,
            boolean unboundedResources,
            boolean putOnly,
            boolean threadCensus) throws Exception {
        recreate(root);
        Path data = root.resolve("data");
        Path policies = root.resolve("config/storage-policies");
        Path devices = root.resolve("config/storage-devices");
        Path diskSets = root.resolve("config/disk-sets");
        Path security = root.resolve("security");
        Files.createDirectories(data);
        Files.createDirectories(policies);
        Files.createDirectories(devices);
        Files.createDirectories(diskSets);
        Files.createDirectories(security);
        Files.copy(projectRoot.resolve(
            "s3-reactive-api-adapter/src/test/resources/storage-policies/plain-streaming.yaml"),
            policies.resolve("plain-streaming.yaml"));
        Files.copy(projectRoot.resolve(
            "storage-engine-reactive-infrastructure/src/main/resources/storage-devices/local-disk-0.yaml"),
            devices.resolve("local-disk-0.yaml"));
        Files.copy(projectRoot.resolve(
            "storage-engine-reactive-infrastructure/src/main/resources/disk-sets/default-diskset.yaml"),
            diskSets.resolve("default-diskset.yaml"));
        Path credentials = security.resolve("credentials.tsv");
        Path key = security.resolve("master.key");
        Path audit = security.resolve("audit.log");
        Files.writeString(credentials, String.join("\t",
            encode(accessKey), encode(secretKey), encode("matched-comparison-principal"), "active") + "\n");
        tighten(credentials);

        String classpath = System.getProperty("surefire.test.class.path",
            System.getProperty("java.class.path"));
        Path mavenRepository = Path.of(System.getProperty("user.home"), ".m2")
            .toAbsolutePath().normalize();
        String name = "magrathea-matched-performance";
        Path log = resultDirectory.resolve("magrathea.log");
        List<String> docker = containerPrefix(
            name, uid, gid, root, unboundedResources);
        docker.addAll(List.of(
            "-v", projectRoot + ":" + projectRoot + ":ro",
            "-v", mavenRepository + ":" + mavenRepository + ":ro"));
        boolean diagnosticJfr = Boolean.getBoolean("matched.magrathea.jfr");
        if (diagnosticJfr) {
            docker.addAll(List.of("-v", resultDirectory.toAbsolutePath()
                + ":/diagnostics:rw"));
        }
        docker.addAll(List.of(
            "-w", projectRoot.resolve("s3-reactive-api-adapter").toString(),
            JAVA_IMAGE,
            "java"));
        if (!unboundedResources) {
            docker.addAll(CONSTRAINED_JVM_OPTIONS);
        }
        if (diagnosticJfr) {
            docker.add("-XX:StartFlightRecording=name=matched-put-profile,settings=profile,"
                + "duration=185s,filename=/diagnostics/magrathea-put-profile.jfr,"
                + "disk=true,maxsize=512m");
        }
        docker.addAll(List.of(
            "-XX:+ExitOnOutOfMemoryError", "-cp", classpath,
            RequirementsTestApp.class.getName(),
            "--spring.profiles.active=storage-engine",
            "--magrathea.object-store.backend=storage-engine",
            "--storage.engine.filesystem.root=/bench/data",
            "--storage.engine.policies.dir=/bench/config/storage-policies",
            "--storage.engine.devices.dir=/bench/config/storage-devices",
            "--storage.engine.disksets.dir=/bench/config/disk-sets",
            "--storage.engine.filesystem.async-io-threads=16",
            "--storage.engine.filesystem.async-io-queue-capacity=256",
            "--storage.engine.filesystem.read-threads=4",
            "--storage.engine.filesystem.read-queue-capacity=128",
            "--storage.health.enabled=" + retirementEnabled,
            "--storage.health.readiness-required=" + retirementEnabled,
            "--server.port=" + port,
            "--spring.main.banner-mode=off",
            "--test.phase3.storage-event-recorder.enabled=false",
            "--s3.security.enabled=true",
            "--s3.security.region=us-east-1",
            "--s3.security.credential-file=/bench/security/credentials.tsv",
            "--s3.security.key-file=/bench/security/master.key",
            "--s3.security.audit-file=/bench/security/audit.log",
            "--s3.capacity.enabled=true",
            "--s3.capacity.max-concurrent-requests=32",
            "--s3.capacity.request-timeout=30s",
            "--s3.capacity.rate-limit-per-second=10000",
            "--s3.capacity.rate-limit-burst=20000",
            "--s3.capacity.max-tcp-connections=128",
            "--s3.security.allow-rules[0].principal=matched-comparison-principal",
            "--s3.security.allow-rules[0].action=s3:CreateBucket",
            "--s3.security.allow-rules[0].bucket=" + MatchedS3Curve.BUCKET,
            "--s3.security.allow-rules[1].principal=matched-comparison-principal",
            "--s3.security.allow-rules[1].action=s3:PutObject",
            "--s3.security.allow-rules[1].bucket=" + MatchedS3Curve.BUCKET,
            "--s3.security.allow-rules[1].key-prefix=perf/",
            "--s3.security.allow-rules[2].principal=matched-comparison-principal",
            "--s3.security.allow-rules[2].action=s3:GetObject",
            "--s3.security.allow-rules[2].bucket=" + MatchedS3Curve.BUCKET,
            "--s3.security.allow-rules[2].key-prefix=perf/",
            "--s3.security.allow-rules[3].principal=matched-comparison-principal",
            "--s3.security.allow-rules[3].action=s3:DeleteObject",
            "--s3.security.allow-rules[3].bucket=" + MatchedS3Curve.BUCKET,
            "--s3.security.allow-rules[3].key-prefix=perf/"));

        runDetached(docker, "cannot start matched Magrathea container");
        ContainerSampler sampler = new ContainerSampler(name);
        sampler.start();
        try {
            awaitContainerLog(name, "Netty started on port " + port, Duration.ofSeconds(90));
            CgroupPhaseObserver phaseResources = new CgroupPhaseObserver(name);
            JvmThreadCensus jvmThreads = threadCensus ? new JvmThreadCensus(name) : null;
            MatchedS3Curve.PhaseObserver observer = jvmThreads == null
                ? phaseResources : new CompositePhaseObserver(phaseResources, jvmThreads);
            if (jvmThreads != null) {
                jvmThreads.capture("idle-after-startup");
            }
            MatchedS3Curve.CurveExecution execution = MatchedS3Curve.run(
                new MatchedS3Curve.Target(URI.create("http://127.0.0.1:" + port),
                    accessKey, secretKey, "PLAIN", true, uniquePutKeys, putOnly),
                sampler::alive, observer);
            MatchedS3Curve.CurveResult curve = execution.result();
            MagratheaRepresentation representation = uniquePutKeys
                ? inspectMagrathea(data, -1, false, 0)
                : null;
            ProductCleanup logicalCleanup = ProductCleanup.notRequested(
                execution.createdObjectCount());
            if (uniquePutKeys) {
                require(representation.references() == execution.createdObjectCount(),
                    "Magrathea latest-reference count differs from unique creates");
                require(representation.manifests() == execution.createdObjectCount(),
                    "Magrathea manifest count differs from unique creates");
                require(representation.payloads() == execution.createdObjectCount(),
                    "Magrathea payload count differs from unique creates");
                require(representation.retainedObsoleteGenerations() == 0,
                    "unique-key curve created obsolete Magrathea generations");
                MatchedS3Curve.LogicalCleanup deleted = execution.deleteCreatedObjects();
                long referencesAfter = awaitFileCount(
                    data.resolve("metadata/s3-object-references"),
                    path -> path.getFileName().toString().endsWith(".properties"),
                    0, Duration.ofMinutes(2));
                logicalCleanup = ProductCleanup.completed(deleted, referencesAfter);
            }
            sampler.stop();
            ContainerResources resources = sampler.result(name, unboundedResources);
            copyContainerLog(name, log, threadCensus);
            String childLog = Files.readString(log);
            String version = between(childLog, " using Java ", " with PID ");
            require(!childLog.contains(accessKey) && !childLog.contains(secretKey),
                "Magrathea credentials leaked to log");
            require(Files.isRegularFile(audit) && Files.size(audit) > 0,
                "Magrathea produced no security audit");
            int maximumMeasuredTasks = phaseResources.results().values().stream()
                .mapToInt(PhaseResources::pidsMaximum).max().orElse(0);
            Map<String, Object> threadEvidence = jvmThreads == null
                ? Map.of("requested", false)
                : jvmThreads.result(Math.max(resources.maximumPids(), maximumMeasuredTasks));

            // The foreground JVM is stopped before the exact timer-free production task runs.
            // Maintenance is never signalled by, awaited by, or concurrent with measured PUTs.
            removeContainer(name);
            long maintenanceStarted = System.nanoTime();
            runBoundedArtifactMaintenance(data);
            long convergenceMillis;
            if (uniquePutKeys) {
                awaitEmptyMagratheaRepresentation(data, Duration.ofMinutes(2));
                convergenceMillis = TimeUnit.NANOSECONDS.toMillis(
                    System.nanoTime() - maintenanceStarted);
                representation = representation.withConvergence(convergenceMillis);
            } else {
                awaitMagratheaConvergence(data, Duration.ofMinutes(2));
                convergenceMillis = TimeUnit.NANOSECONDS.toMillis(
                    System.nanoTime() - maintenanceStarted);
                representation = inspectMagrathea(data, convergenceMillis, false, 0);
            }
            return new ProductResult("MAGRATHEA", version.trim(), JAVA_IMAGE,
                "PLAIN", curve, resources, phaseResources.results(), threadEvidence,
                representation.toMap(), logicalCleanup);
        } finally {
            sampler.stop();
            if (containerRunning(name)) {
                copyContainerLog(name, log, threadCensus);
            }
            removeContainer(name);
        }
    }

    private static ProductResult runMinio(
            Path resultDirectory,
            Path root,
            int port,
            int uid,
            int gid,
            String accessKey,
            String secretKey,
            boolean uniquePutKeys,
            boolean unboundedResources,
            boolean putOnly) throws Exception {
        recreate(root);
        Files.createDirectories(root.resolve("data"));
        String rootAccess = "ROOT" + randomHex(10).toUpperCase(Locale.ROOT);
        String rootSecret = randomBase64(36);
        Path policy = root.resolve("scoped-policy.json");
        Files.writeString(policy, """
            {
              "Version": "2012-10-17",
              "Statement": [
                {"Effect":"Allow","Action":["s3:GetBucketLocation","s3:ListBucket"],"Resource":["arn:aws:s3:::%s"]},
                {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject"],"Resource":["arn:aws:s3:::%s/*"]}
              ]
            }
            """.formatted(MatchedS3Curve.BUCKET, MatchedS3Curve.BUCKET));
        String name = "minio-matched-performance";
        Path log = resultDirectory.resolve("minio.log");
        List<String> docker = containerPrefix(
            name, uid, gid, root, unboundedResources);
        List<String> credentials = List.of(
            "MINIO_ROOT_USER=" + rootAccess,
            "MINIO_ROOT_PASSWORD=" + rootSecret);
        List<String> declared = new ArrayList<>();
        for (String entry : concat(credentials, MINIO_ENVIRONMENT)) {
            declared.addAll(List.of("-e", entry));
        }
        docker.addAll(declared);
        docker.addAll(List.of(
            MINIO_IMAGE,
            "server", "/bench/data", "--address", "127.0.0.1:" + port,
            "--console-address", "127.0.0.1:" + availablePort()));
        runDetached(docker, "cannot start matched MinIO container");
        ContainerSampler sampler = new ContainerSampler(name);
        sampler.start();
        try {
            awaitHttp("http://127.0.0.1:" + port + "/minio/health/ready",
                Duration.ofSeconds(90));
            configureMinioPrincipal(name, port, rootAccess, rootSecret,
                accessKey, secretKey);
            CgroupPhaseObserver phaseResources = new CgroupPhaseObserver(name);
            MatchedS3Curve.CurveExecution execution = MatchedS3Curve.run(
                new MatchedS3Curve.Target(URI.create("http://127.0.0.1:" + port),
                    accessKey, secretKey, "STANDARD", false, uniquePutKeys, putOnly),
                sampler::alive, phaseResources);
            MatchedS3Curve.CurveResult curve = execution.result();
            String adminInfo = minioClient(name, List.of(
                "admin", "info", "--json", "local"), true);
            Files.writeString(resultDirectory.resolve("minio-admin-info.json"), adminInfo);
            Path minioData = root.resolve("data");
            MinioRepresentation representation = inspectMinio(minioData, adminInfo);
            ProductCleanup logicalCleanup = ProductCleanup.notRequested(
                execution.createdObjectCount());
            if (uniquePutKeys) {
                require(representation.objectMetadataFiles() == execution.createdObjectCount(),
                    "MinIO metadata count differs from unique creates");
                require(representation.payloadPartFiles() == execution.createdObjectCount(),
                    "MinIO payload count differs from unique creates");
                MatchedS3Curve.LogicalCleanup deleted = execution.deleteCreatedObjects();
                long metadataAfter = awaitFileCount(
                    minioData.resolve(MatchedS3Curve.BUCKET),
                    path -> path.getFileName().toString().equals("xl.meta"),
                    0, Duration.ofMinutes(2));
                logicalCleanup = ProductCleanup.completed(deleted, metadataAfter);
            }
            sampler.stop();
            ContainerResources resources = sampler.result(name, unboundedResources);
            copyContainerLog(name, log);
            String childLog = Files.readString(log);
            String version = lineValue(childLog, "Version: ");
            require(!childLog.contains(accessKey) && !childLog.contains(secretKey)
                    && !childLog.contains(rootAccess) && !childLog.contains(rootSecret),
                "MinIO credentials leaked to log");
            return new ProductResult("MINIO", version.trim(), MINIO_IMAGE,
                "STANDARD-single-drive-EC0", curve, resources,
                phaseResources.results(), Map.of(
                    "requested", false,
                    "maximumOperatingSystemTasks", resources.maximumPids(),
                    "note", "Go goroutines are not JVM threads and were not introspected"),
                representation.toMap(), logicalCleanup);
        } finally {
            sampler.stop();
            copyContainerLog(name, log);
            removeContainer(name);
        }
    }

    private static List<String> containerPrefix(
            String name,
            int uid,
            int gid,
            Path root,
            boolean unboundedResources) {
        List<String> command = new ArrayList<>(List.of(
            "docker", "run", "-d", "--rm", "--name", name,
            "--network", "host"));
        if (!unboundedResources) {
            command.addAll(CONSTRAINED_DOCKER_LIMITS);
        }
        command.addAll(List.of(
            "--user", uid + ":" + gid,
            "--read-only", "--tmpfs", "/tmp:rw,exec,size=134217728",
            "-e", "HOME=/tmp", "-v", root.toAbsolutePath() + ":/bench:rw"));
        return command;
    }

    private static void configureMinioPrincipal(
            String container,
            int port,
            String rootAccess,
            String rootSecret,
            String accessKey,
            String secretKey) throws Exception {
        minioClient(container, List.of("alias", "set", "local",
            "http://127.0.0.1:" + port, rootAccess, rootSecret), false);
        minioClient(container, List.of("mb", "--ignore-existing",
            "local/" + MatchedS3Curve.BUCKET), false);
        minioClient(container, List.of("admin", "user", "add", "local",
            accessKey, secretKey), false);
        minioClient(container, List.of("admin", "policy", "create", "local",
            "matched-curve-policy", "/bench/scoped-policy.json"), false);
        minioClient(container, List.of("admin", "policy", "attach", "local",
            "matched-curve-policy", "--user", accessKey), false);
    }

    private static String minioClient(
            String container, List<String> arguments, boolean capture) throws Exception {
        List<String> command = new ArrayList<>(List.of(
            "docker", "exec", "-e", "MC_CONFIG_DIR=/tmp/mc", container, "mc"));
        command.addAll(arguments);
        return command(command, Duration.ofSeconds(30), capture,
            "MinIO administration command failed");
    }

    private static long awaitMagratheaConvergence(Path root, Duration timeout)
            throws Exception {
        long started = System.nanoTime();
        long deadline = started + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            try {
                MagratheaRepresentation representation = inspectMagrathea(
                    root, 0, true, -1);
                if (representation.references() == 249
                        && representation.manifests() == 249
                        && representation.payloads() == 249
                        && representation.storedObjectIndexFiles() == 0
                        && representation.pendingMarkers() == 0
                        && representation.temporaryFiles() == 0) {
                    return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                }
            } catch (IOException | java.io.UncheckedIOException concurrentRetirement) {
                // Physical retirement mutates the tree while the observation walks it.
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Magrathea physical maintenance did not converge");
    }

    private static void runBoundedArtifactMaintenance(Path data) {
        try (StorageEngineReactiveS3ObjectRepository repository =
                new StorageEngineReactiveS3ObjectRepository(null, null, data.toString())) {
            for (int cycle = 0; cycle < 128; cycle++) {
                var report = repository.runArtifactMaintenance(4096)
                    .block(Duration.ofMinutes(1));
                require(report != null && report.failures() == 0,
                    "post-phase maintenance page failed");
                if (!report.incomplete()) {
                    return;
                }
            }
        }
        throw new AssertionError("post-phase maintenance exhausted its finite cycle budget");
    }

    private static void awaitEmptyMagratheaRepresentation(Path root, Duration timeout)
            throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            MagratheaRepresentation representation = inspectMagrathea(root, 0, false, 0);
            long wholeObjectFiles = count(root.resolve("nodes"), path ->
                path.toString().replace('\\', '/').contains("/whole-objects/")
                    && Files.isRegularFile(path));
            if (representation.references() == 0
                    && representation.manifests() == 0
                    && representation.payloads() == 0
                    && wholeObjectFiles == 0
                    && representation.storedObjectIndexFiles() == 0
                    && representation.pendingMarkers() == 0
                    && representation.temporaryFiles() == 0) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Magrathea signed cleanup did not reach physical convergence");
    }

    private static long retirementWorkerThreadCount(String container) throws Exception {
        long pid = Long.parseLong(command(List.of("docker", "inspect", "--format",
            "{{.State.Pid}}", container), Duration.ofSeconds(10)).trim());
        require(pid > 0, "Magrathea container has no host PID for thread inspection");
        Path tasks = Path.of("/proc", Long.toString(pid), "task");
        try (var taskDirectories = Files.list(tasks)) {
            return taskDirectories.filter(Files::isDirectory).filter(task -> {
                try {
                    return Files.readString(task.resolve("comm")).trim()
                        .startsWith("storage-artif");
                } catch (java.nio.file.NoSuchFileException departedThread) {
                    return false;
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            }).count();
        }
    }

    private static MagratheaRepresentation inspectMagrathea(
            Path root,
            long convergenceMillis,
            boolean retirementEnabled,
            long retirementWorkers) throws IOException {
        long references = count(root.resolve("metadata/s3-object-references"),
            path -> path.getFileName().toString().endsWith(".properties"));
        long manifests = count(root.resolve("metadata/manifests"),
            path -> path.getFileName().toString().endsWith(".properties"));
        long payloads = count(root.resolve("nodes"), path -> {
            String normalized = path.toString().replace('\\', '/');
            return normalized.contains("/whole-objects/")
                && !path.getFileName().toString().endsWith(".sha256");
        });
        long storedObjectIndexFiles = count(root.resolve("metadata/objects"),
            Files::isRegularFile);
        long pending = count(root.resolve("metadata/gc/pending"),
            path -> path.getFileName().toString().endsWith(".pending"));
        long temporary = count(root, path -> {
            String name = path.getFileName().toString();
            return name.contains(".tmp.") || name.endsWith(".tmp") || name.endsWith(".part");
        });
        return new MagratheaRepresentation(
            references, manifests, payloads, storedObjectIndexFiles,
            pending, temporary, convergenceMillis, retirementEnabled,
            retirementWorkers, Math.max(0, manifests - references));
    }

    private static MinioRepresentation inspectMinio(Path root, String adminInfo)
            throws IOException {
        Path bucket = root.resolve(MatchedS3Curve.BUCKET);
        long metadata = count(bucket,
            path -> path.getFileName().toString().equals("xl.meta"));
        long payloadParts = count(bucket,
            path -> path.getFileName().toString().equals("part.1"));
        long temporary = count(bucket, path -> {
            String name = path.getFileName().toString();
            return name.endsWith(".tmp") || name.startsWith(".minio.sys.tmp");
        });
        require(adminInfo.contains("\"totalSets\":[1]")
                || adminInfo.contains("\"totalSets\": [1]"),
            "MinIO did not report one standalone set");
        require(adminInfo.contains("\"totalDrivesPerSet\":[1]")
                || adminInfo.contains("\"totalDrivesPerSet\": [1]"),
            "MinIO did not report one drive per set");
        require(adminInfo.contains("\"standardSCParity\":0")
                || adminInfo.contains("\"standardSCParity\": 0"),
            "MinIO did not report standard parity zero");
        return new MinioRepresentation(metadata, payloadParts, temporary,
            1, 1, 0, true);
    }

    private static long awaitFileCount(
            Path root,
            java.util.function.Predicate<Path> predicate,
            long expected,
            Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        long observed = -1;
        while (System.nanoTime() < deadline) {
            try {
                observed = count(root, predicate);
                if (observed == expected) {
                    return observed;
                }
            } catch (IOException | java.io.UncheckedIOException concurrentCleanup) {
                // Product cleanup may remove a directory while the external observation walks it.
            }
            Thread.sleep(100);
        }
        throw new AssertionError(
            "file count did not reach " + expected + "; observed " + observed);
    }

    private static long count(
            Path root, java.util.function.Predicate<Path> predicate) throws IOException {
        if (!Files.exists(root)) {
            return 0;
        }
        try (var paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile).filter(predicate).count();
        }
    }

    private static List<MatchedS3Curve.PhaseResult> sortedPhases(
            MatchedS3Curve.CurveResult curve) {
        return curve.phases().stream()
            .sorted(Comparator.comparing(MatchedS3Curve.PhaseResult::phaseId)).toList();
    }

    private static HostInterference captureHostInterference(
            Path directory, boolean required) throws IOException {
        String configured = System.getProperty("matched.host-interference-file", "").trim();
        if (configured.isEmpty()) {
            require(!required,
                "no-retirement MinIO diagnostic requires matched.host-interference-file");
            return null;
        }
        Path source = Path.of(configured).toAbsolutePath().normalize();
        require(Files.isRegularFile(source), "host-interference source is missing");
        List<String> lines = Files.readAllLines(source, StandardCharsets.UTF_8);
        require(lines.size() > 1 && lines.getFirst().startsWith("timestamp\t"),
            "host-interference evidence has no samples");
        String[] header = lines.getFirst().split("\t", -1);
        int namingColumn = -1;
        for (int column = 0; column < header.length; column++) {
            if (header[column].trim().equals("foreignProcesses")) {
                namingColumn = column;
            }
        }
        require(namingColumn > 0,
            "host-interference sampler must declare a foreignProcesses column naming every "
                + "CPU-active process that is not the product under test, its client, or the harness");
        List<InterferenceSample> samples = new ArrayList<>();
        for (String line : lines.subList(1, lines.size())) {
            String[] fields = line.split("\t", -1);
            require(fields.length > namingColumn, "malformed host-interference sample " + line);
            long epochMillis = epochMillis(fields[0].trim());
            List<String> processes = new ArrayList<>();
            String cell = fields[namingColumn].trim();
            if (!cell.isEmpty()) {
                for (String entry : cell.split(";")) {
                    String trimmed = entry.trim();
                    require(PROCESS_ENTRY.matcher(trimmed).matches(),
                        "foreign process is not recorded as name=pid=cpuPercent: " + trimmed);
                    double cpuPercent = Double.parseDouble(trimmed.split("=")[2]);
                    require(cpuPercent > 0.0,
                        "only CPU-active foreign processes may be named: " + trimmed);
                    processes.add(trimmed);
                }
            }
            samples.add(new InterferenceSample(epochMillis, List.copyOf(processes)));
        }
        int foreignCpuActiveSamples = (int) samples.stream()
            .filter(sample -> !sample.processes().isEmpty())
            .count();
        Path artifact = directory.resolve("host-interference.tsv");
        Files.writeString(artifact, String.join("\n", lines) + "\n",
            StandardCharsets.UTF_8);
        return new HostInterference(samples.size(), foreignCpuActiveSamples, List.copyOf(samples),
            artifact);
    }

    private static final java.util.regex.Pattern PROCESS_ENTRY =
        java.util.regex.Pattern.compile("[A-Za-z0-9_./+-]+=[0-9]+=[0-9]+(?:\\.[0-9]+)?");

    private static long epochMillis(String value) {
        try {
            if (value.matches("[0-9]{13,}")) {
                return Long.parseLong(value);
            }
            double seconds = Double.parseDouble(value.replaceAll(",", "."));
            long millis = (long) (seconds * 1_000.0);
            require(millis > 100_000_000_000L,
                "host-interference timestamp is not an epoch: " + value);
            return millis;
        } catch (NumberFormatException invalid) {
            throw new AssertionError("host-interference timestamp is not numeric: " + value);
        }
    }

    private static void writeEvidence(
            Result result, FileStore fileStore, String accessKey, String secretKey)
            throws Exception {
        require(!Boolean.getBoolean("matched.magrathea.jfr"),
            "diagnostic JFR runs are profiling-only and cannot publish comparison evidence");
        Path directory = result.resultDirectory();
        HostInterference interference = result.interference();
        Map<String, Object> manifest = new LinkedHashMap<>();
        manifest.put("schemaVersion", 4);
        manifest.put("schemaVersion4Change",
            "cgroup phase windows recorded as epoch milliseconds, interference samples published "
                + "individually with a mandatory foreignProcesses naming column, and the observed "
                + "counter renamed from llamaServerObservedSamples to foreignCpuActiveSamples");
        manifest.put("sourceRevision", result.sourceRevision());
        manifest.put("dirtyTree", false);
        manifest.put("mode", result.mode());
        manifest.put("magratheaRuntimeRetirementEnabled",
            result.magratheaRetirementEnabled());
        manifest.put("uniquePutKeys", result.uniquePutKeys());
        manifest.put("putOnlyMeasuredPhases", result.putOnly());
        manifest.put("magratheaThreadCensusRequested", result.threadCensusRequested());
        manifest.put("logicalCleanupAfterMeasuredPhases", result.uniquePutKeys());
        manifest.put("observedAt", Instant.now().toString());
        manifest.put("productOrder", result.productOrder());
        manifest.put("endpoint", "real loopback TCP through sequential host-network containers");
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("mode", result.unboundedResources()
            ? "host-unrestricted" : "finite-cgroup");
        envelope.put("cpuLimitNanoCpus", result.unboundedResources()
            ? 0 : CPUS * 1_000_000_000L);
        envelope.put("memoryLimitBytes", result.unboundedResources()
            ? 0 : MEMORY_BYTES);
        envelope.put("swapLimitBytes", result.unboundedResources()
            ? 0 : MEMORY_BYTES);
        envelope.put("pidsLimit", result.unboundedResources() ? 0 : PIDS);
        envelope.put("jvmActiveProcessorOverride", result.unboundedResources() ? 0 : CPUS);
        envelope.put("declaredAs", result.unboundedResources()
            ? "no imposed ceiling; comparison of record"
            : "deliberate budget for bounded behavior; not a product requirement and not a "
                + "comparison condition");
        manifest.put("resourceEnvelope", envelope);
        manifest.put("runtimePolicy", result.runtimePolicy());
        Map<String, Object> workload = new LinkedHashMap<>();
        workload.put("objectBytes", MatchedS3Curve.OBJECT_BYTES);
        workload.put("warmupSeconds", MatchedS3Curve.WARMUP_SECONDS);
        workload.put("phaseSeconds", MatchedS3Curve.PHASE_SECONDS);
        workload.put("repetitions", result.putOnly()
            ? MatchedS3Curve.PUT_ONLY_REPETITIONS : MatchedS3Curve.REPETITIONS);
        workload.put("operations", result.putOnly() ? List.of("PUT") : List.of("PUT", "GET"));
        workload.put("concurrency", MatchedS3Curve.CONCURRENCY);
        workload.put("model", "closed-loop-no-pacing");
        workload.put("phaseIdentity", "operation-repetition-concurrency");
        workload.put("putKeyStrategy", result.uniquePutKeys()
            ? "never-reused-per-successful-put" : "bounded-overwrite-slots");
        workload.put("logicalCleanup", result.uniquePutKeys()
            ? "signed-delete-after-all-measured-phases" : "root-only");
        manifest.put("workload", workload);
        manifest.put("filesystem", Map.of(
            "name", fileStore.name(), "type", fileStore.type()));
        Map<String, Object> host = new LinkedHashMap<>();
        host.put("kernel", command(List.of("uname", "-srmo"),
            Duration.ofSeconds(10)).trim());
        host.put("dockerVersion", command(List.of("docker", "version", "--format",
            "{{.Server.Version}}"), Duration.ofSeconds(20)).trim());
        host.put("backgroundContainers", command(List.of("docker", "ps", "--format",
            "{{.Names}}={{.Image}}"), Duration.ofSeconds(20)).lines().sorted().toList());
        if (interference != null) {
            host.put("externalInterferenceSamples", interference.samples());
            host.put("foreignCpuActiveSamples", interference.foreignCpuActiveSamples());
            host.put("hostInterferenceSamples", interference.detailed().stream()
                .map(sample -> {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("epochMillis", sample.epochMillis());
                    row.put("foreignProcesses", sample.processes());
                    return row;
                }).toList());
        }
        manifest.put("host", host);
        manifest.put("products", Map.of(
            "magrathea", productMap(result.magrathea()),
            "minio", productMap(result.minio())));
        manifest.put("perProductPhaseObservations", Map.of(
            "magrathea", result.magrathea().curve().phases().size(),
            "minio", result.minio().curve().phases().size(),
            "crossProductRatioPublished", false));
        manifest.put("integrity", Map.of(
            "magratheaCheckedGets", result.magrathea().curve().checksummedGets(),
            "minioCheckedGets", result.minio().curve().checksummedGets(),
            "magratheaSampledPuts", result.magrathea().curve().sampledPuts(),
            "minioSampledPuts", result.minio().curve().sampledPuts(),
            "corruptions", 0, "requestFailures", 0));
        manifest.put("cleanup", Map.of(
            "transientCredentialsRemoved", result.cleanupComplete(),
            "storageRootsRemoved", result.cleanupComplete(),
            "containersRemoved", result.cleanupComplete(),
            "credentialValuesRecorded", false,
            "magratheaLogicalDeletes", result.magrathea().logicalCleanup().successfulDeletes(),
            "minioLogicalDeletes", result.minio().logicalCleanup().successfulDeletes()));
        manifest.put("scope", Map.of(
            "matched", List.of("host", "filesystem", "absence of cgroup limits",
                "SigV4 credentials", "client", "unique-key strategy", "payloads",
                "concurrency", "warm-up", "phase order", "integrity",
                "phase cgroup observations", "phase maximum OS-task sampling",
                "post-phase logical cleanup"),
            "productSpecific", List.of("runtime", "metadata layout", "storage-class token",
                "audit implementation"),
            "createSemantics", "every successful PUT uses a never-reused key on both products"));
        manifest.put("disclaimer", result.disclaimer());
        Path resultFile = directory.resolve("result.json");
        Files.writeString(resultFile,
            JSON.writerWithDefaultPrettyPrinter().writeValueAsString(manifest) + "\n");

        String summary = summary(result, sha256Hex(Files.readAllBytes(resultFile)));
        Path summaryFile = directory.resolve("summary.md");
        Files.writeString(summaryFile, summary);
        List<Path> artifacts = new ArrayList<>(List.of(resultFile, summaryFile,
            directory.resolve("magrathea.log"), directory.resolve("minio.log"),
            directory.resolve("minio-admin-info.json")));
        if (interference != null) {
            artifacts.add(interference.artifact());
        }
        StringBuilder checksums = new StringBuilder();
        for (Path artifact : artifacts) {
            require(Files.isRegularFile(artifact), "missing evidence artifact " + artifact);
            checksums.append(sha256Hex(Files.readAllBytes(artifact))).append("  ")
                .append(artifact.getFileName()).append('\n');
        }
        Files.writeString(directory.resolve("evidence.sha256"), checksums);
        String evidence = Files.readString(resultFile) + summary
            + Files.readString(directory.resolve("magrathea.log"))
            + Files.readString(directory.resolve("minio.log"))
            + Files.readString(directory.resolve("minio-admin-info.json"))
            + (interference == null ? "" : Files.readString(interference.artifact()));
        require(!evidence.contains(accessKey) && !evidence.contains(secretKey),
            "transient comparison credentials leaked to evidence");
        require(!evidence.contains("Authorization:"),
            "raw Authorization header leaked to evidence");
    }

    private static Map<String, Object> productMap(ProductResult product) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("product", product.product());
        map.put("version", product.version());
        map.put("image", product.image());
        map.put("storageMode", product.storageMode());
        map.put("successfulOperations", product.curve().successfulOperations());
        map.put("payloadBytes", product.curve().payloadBytes());
        map.put("checksummedGets", product.curve().checksummedGets());
        map.put("sampledPuts", product.curve().sampledPuts());
        map.put("phases", product.curve().phases().stream()
            .map(MatchedMinioComparisonValidation::phaseMap).toList());
        map.put("phaseResources", new TreeMap<>(product.phaseResources()));
        map.put("threadCensus", product.threadCensus());
        map.put("resources", Map.of(
            "maximumMemoryBytes", product.resources().maximumMemoryBytes(),
            "maximumCpuPercent", product.resources().maximumCpuPercent(),
            "maximumPids", product.resources().maximumPids(),
            "samples", product.resources().samples(),
            "oomKilled", product.resources().oomKilled(),
            "restartCount", product.resources().restartCount(),
            "nanoCpus", product.resources().nanoCpus(),
            "memoryLimitBytes", product.resources().memoryLimitBytes(),
            "pidsLimit", product.resources().pidsLimit()));
        map.put("representation", product.representation());
        ProductCleanup cleanup = product.logicalCleanup();
        map.put("logicalCleanup", Map.of(
            "requested", cleanup.requested(),
            "createdObjects", cleanup.createdObjects(),
            "successfulDeletes", cleanup.successfulDeletes(),
            "sampledNotFoundChecks", cleanup.sampledNotFoundChecks(),
            "retries", cleanup.retries(),
            "failures", cleanup.failures(),
            "authoritativeObjectsAfterCleanup", cleanup.authoritativeObjectsAfterCleanup()));
        return map;
    }

    private static Map<String, Object> phaseMap(MatchedS3Curve.PhaseResult phase) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("phaseId", phase.phaseId());
        map.put("operation", phase.operation().name());
        map.put("repetition", phase.repetition());
        map.put("concurrency", phase.concurrency());
        map.put("elapsedMillis", phase.elapsedMillis());
        map.put("successfulOperations", phase.successfulOperations());
        map.put("payloadBytes", phase.payloadBytes());
        map.put("operationsPerSecond", phase.operationsPerSecond());
        map.put("mibPerSecond", phase.mibPerSecond());
        map.put("p50Millis", phase.p50Millis());
        map.put("p95Millis", phase.p95Millis());
        map.put("p99Millis", phase.p99Millis());
        map.put("maximumMillis", phase.maximumMillis());
        map.put("unexpectedResponses", phase.unexpectedResponses());
        map.put("timeouts", phase.timeouts());
        map.put("admissionRejections", phase.admissionRejections());
        map.put("corruptions", phase.corruptions());
        return map;
    }

    private static List<String> concat(List<String> first, List<String> second) {
        List<String> merged = new ArrayList<>(first);
        merged.addAll(second);
        return merged;
    }

    @SuppressWarnings("unchecked")
    private static int threadFamilyCount(
            ProductResult product, String censusField, String family) {
        Object counts = product.threadCensus().get(censusField);
        if (!(counts instanceof Map<?, ?>)) {
            return 0;
        }
        return ((Map<String, Integer>) counts).getOrDefault(family, 0);
    }

    private static String summary(Result result, String resultChecksum) {
        StringBuilder table = new StringBuilder();
        table.append("| Product | Phase | Successful operations | MiB/s | p50 | p95 | p99 | max |\n")
            .append("|---|---|---:|---:|---:|---:|---:|---:|\n");
        for (Map.Entry<String, ProductResult> product : List.of(
                Map.entry("Magrathea", result.magrathea()),
                Map.entry("MinIO", result.minio()))) {
            for (MatchedS3Curve.PhaseResult row : sortedPhases(product.getValue().curve())) {
                table.append("| ").append(product.getKey()).append(" | ").append(row.phaseId())
                    .append(" | ").append(row.successfulOperations()).append(" | ")
                    .append(String.format(Locale.ROOT, "%.2f", row.mibPerSecond())).append(" | ")
                    .append(row.p50Millis()).append(" | ").append(row.p95Millis()).append(" | ")
                    .append(row.p99Millis()).append(" | ").append(row.maximumMillis()).append(" |\n");
            }
        }
        return """
            # Magrathea / MinIO one-MiB observation

            - Result SHA-256: `%s`
            - Source revision: `%s`
            - Mode: `%s`
            - Product order: `%s`
            - Envelope per server: `%s`; sequential host-network containers
            - Magrathea runtime retirement enabled: `%s`
            - PUT key strategy: `%s`
            - Post-phase logical deletes: Magrathea %,d; MinIO %,d
            - Workload: same scoped SigV4 principal, compiled client, payloads, warm-up, phases, and integrity checks
            - Measured operations: `%s`
            - Magrathea operations: %,d; MinIO operations: %,d; failures/corruptions: zero
            - Maximum OS tasks: Magrathea %d; MinIO %d
            - Maximum post-phase Magrathea dump threads: %s
            - Reactor bounded-elastic threads, post-warm-up to measured maximum: %d -> %d
            - Shared asynchronous-file workers, measured maximum/configured bound: %d/%d
            - Request-deadline timers, maximum: %d
            - Default Reactor parallel workers, maximum: %d
            - Default unnamed JDK asynchronous-file workers, maximum: %d

            %s

            %s.
            """.formatted(resultChecksum, result.sourceRevision(), result.mode(),
            result.productOrder(), result.unboundedResources()
                ? "host-unrestricted: no CPU/memory/swap/PID/JVM-processor limit"
                : "4 CPUs / 768 MiB / 512 PIDs",
            result.magratheaRetirementEnabled(),
            result.uniquePutKeys() ? "never-reused-per-successful-put" : "bounded-overwrite-slots",
            result.magrathea().logicalCleanup().successfulDeletes(),
            result.minio().logicalCleanup().successfulDeletes(),
            result.putOnly() ? "PUT only" : "PUT and cache-hot GET",
            result.magrathea().curve().successfulOperations(),
            result.minio().curve().successfulOperations(),
            result.magrathea().resources().maximumPids(),
            result.minio().resources().maximumPids(),
            result.magrathea().threadCensus().getOrDefault("maximumDumpThreads", "not requested"),
            threadFamilyCount(result.magrathea(), "postWarmupFamilyCounts", "reactor-bounded-elastic"),
            threadFamilyCount(result.magrathea(), "maximumMeasuredPhaseFamilyCounts", "reactor-bounded-elastic"),
            threadFamilyCount(result.magrathea(), "maximumMeasuredPhaseFamilyCounts", "storage-async-file"),
            16,
            threadFamilyCount(result.magrathea(), "maximumFamilyCounts", "s3-request-deadline"),
            threadFamilyCount(result.magrathea(), "maximumFamilyCounts", "reactor-parallel"),
            threadFamilyCount(result.magrathea(), "maximumFamilyCounts", "jdk-default-asynchronous-file-channel"),
            table, result.disclaimer());
    }

    private static void runDetached(List<String> command, String failure) throws Exception {
        command(command, Duration.ofMinutes(2), false, failure);
    }

    private static void awaitContainerLog(
            String container, String marker, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            String logs = command(List.of("docker", "logs", container),
                Duration.ofSeconds(10), true, "cannot read container log");
            if (logs.contains(marker)) {
                return;
            }
            require(containerRunning(container), "container exited before readiness: " + container);
            Thread.sleep(250);
        }
        throw new AssertionError("container did not reach readiness: " + container);
    }

    private static void awaitHttp(String url, Duration timeout) throws Exception {
        HttpClient client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2)).build();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            try {
                HttpResponse<Void> response = client.send(
                    HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(2)).GET().build(),
                    HttpResponse.BodyHandlers.discarding());
                if (response.statusCode() == 200) {
                    return;
                }
            } catch (IOException ignored) {
                // Retry until the declared readiness deadline.
            }
            Thread.sleep(250);
        }
        throw new AssertionError("HTTP readiness deadline exceeded: " + url);
    }

    private static String between(String content, String prefix, String suffix) {
        int start = content.indexOf(prefix);
        require(start >= 0, "version prefix missing from sanitized product log");
        start += prefix.length();
        int end = content.indexOf(suffix, start);
        require(end > start, "version suffix missing from sanitized product log");
        return content.substring(start, end).trim();
    }

    private static String lineValue(String content, String prefix) {
        return content.lines()
            .filter(line -> line.startsWith(prefix))
            .map(line -> line.substring(prefix.length()).trim())
            .findFirst()
            .orElseThrow(() -> new AssertionError(
                "version line missing from sanitized product log"));
    }

    private static boolean containerRunning(String name) {
        try {
            return "true".equals(command(List.of("docker", "inspect", "--format",
                "{{.State.Running}}", name), Duration.ofSeconds(5)).trim());
        } catch (Exception | AssertionError failure) {
            return false;
        }
    }

    private static void copyContainerLog(String name, Path destination) {
        copyContainerLog(name, destination, false);
    }

    private static void copyContainerLog(
            String name, Path destination, boolean sanitizeJvmThreadDumps) {
        try {
            String logs = command(List.of("docker", "logs", name),
                Duration.ofSeconds(20), true, "cannot capture container log");
            Files.writeString(destination, sanitizeJvmThreadDumps
                ? withoutRawJvmThreadDumps(logs) : logs);
        } catch (Exception | AssertionError ignored) {
            // Preserve the primary failure; successful paths assert the log later.
        }
    }

    private static String withoutRawJvmThreadDumps(String logs) {
        StringBuilder sanitized = new StringBuilder(logs.length());
        boolean skipping = false;
        for (String line : logs.split("\\R", -1)) {
            if (line.startsWith("Full thread dump OpenJDK")) {
                skipping = true;
                sanitized.append("[raw JVM thread dump removed after census extraction]\\n");
                continue;
            }
            if (skipping) {
                if (line.startsWith("  class space")) {
                    skipping = false;
                }
                continue;
            }
            sanitized.append(line).append('\n');
        }
        require(!skipping, "incomplete JVM thread dump in container log");
        return sanitized.toString();
    }

    private static void removeContainer(String name) {
        try {
            command(List.of("docker", "rm", "-f", name),
                Duration.ofSeconds(30), false, "cannot remove container");
        } catch (Exception | AssertionError ignored) {
            // Idempotent best-effort cleanup; caller separately checks runtime roots.
        }
    }

    private static void pullIfMissing(String image) throws Exception {
        try {
            command(List.of("docker", "image", "inspect", image),
                Duration.ofSeconds(20), false, "image inspect failed");
        } catch (Exception missing) {
            command(List.of("docker", "pull", image), Duration.ofMinutes(10), false,
                "cannot pull pinned comparison image");
        }
    }

    private static String command(List<String> command, Duration timeout) throws Exception {
        return command(command, timeout, true, "command failed");
    }

    private static String command(
            List<String> command, Duration timeout, boolean capture, String failureMessage)
            throws Exception {
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        var bytes = new java.io.ByteArrayOutputStream();
        var readFailure = new java.util.concurrent.atomic.AtomicReference<IOException>();
        Thread outputReader = Thread.ofVirtual().name("matched-command-output-reader").start(() -> {
            try {
                process.getInputStream().transferTo(bytes);
            } catch (IOException failure) {
                readFailure.set(failure);
            }
        });
        boolean exited = process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
        if (!exited) {
            process.destroyForcibly();
            process.waitFor(5, TimeUnit.SECONDS);
        }
        outputReader.join(5_000);
        require(!outputReader.isAlive(), failureMessage + " (output reader did not terminate)");
        if (!exited) {
            throw new AssertionError(failureMessage + " (timeout)");
        }
        if (readFailure.get() != null) {
            throw new AssertionError(failureMessage + " (cannot read output)", readFailure.get());
        }
        String output = bytes.toString(StandardCharsets.UTF_8);
        if (process.exitValue() != 0) {
            throw new AssertionError(failureMessage + " (exit " + process.exitValue() + ")");
        }
        return capture ? output : "";
    }

    private static Path projectRoot() {
        Path current = Path.of("").toAbsolutePath().normalize();
        while (current != null) {
            if (Files.isRegularFile(current.resolve("pom.xml"))
                    && Files.isDirectory(current.resolve("s3-reactive-api-adapter"))) {
                return current;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("cannot locate project root");
    }

    private static int availablePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
    }

    private static String randomHex(int bytes) {
        byte[] value = new byte[bytes];
        new SecureRandom().nextBytes(value);
        return HexFormat.of().formatHex(value);
    }

    private static String randomBase64(int bytes) {
        byte[] value = new byte[bytes];
        new SecureRandom().nextBytes(value);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value);
    }

    private static String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding()
            .encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static void tighten(Path path) throws IOException {
        try {
            Files.setPosixFilePermissions(path,
                EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
        } catch (UnsupportedOperationException ignored) {
            // The matched Linux gate records its filesystem and separately removes credentials.
        }
    }

    private static void recreate(Path path) throws IOException {
        deleteRecursively(path);
        Files.createDirectories(path);
    }

    private static void deleteRecursively(Path root) {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (var paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException error) {
                    throw new java.io.UncheckedIOException(error);
                }
            });
        } catch (IOException error) {
            throw new java.io.UncheckedIOException(error);
        }
    }

    private static String sha256Hex(byte[] value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value));
        } catch (Exception failure) {
            throw new IllegalStateException("SHA-256 unavailable", failure);
        }
    }

    private static long parseBytes(String value) {
        String normalized = value.trim().replace(" ", "");
        String[] suffixes = {"KiB", "MiB", "GiB", "kB", "MB", "GB", "B"};
        double multiplier = 1;
        String number = normalized;
        for (String suffix : suffixes) {
            if (normalized.endsWith(suffix)) {
                number = normalized.substring(0, normalized.length() - suffix.length());
                multiplier = switch (suffix) {
                    case "KiB" -> 1024;
                    case "MiB" -> 1024 * 1024;
                    case "GiB" -> 1024 * 1024 * 1024L;
                    case "kB" -> 1000;
                    case "MB" -> 1000 * 1000;
                    case "GB" -> 1000 * 1000 * 1000L;
                    default -> 1;
                };
                break;
            }
        }
        return (long) (Double.parseDouble(number) * multiplier);
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    record Result(
        Path resultDirectory,
        String sourceRevision,
        String mode,
        boolean magratheaRetirementEnabled,
        boolean uniquePutKeys,
        boolean unboundedResources,
        boolean putOnly,
        boolean threadCensusRequested,
        String disclaimer,
        List<String> productOrder,
        ProductResult magrathea,
        ProductResult minio,
        Map<String, Object> runtimePolicy,
        HostInterference interference,
        boolean cleanupComplete) {
        Result {
            productOrder = List.copyOf(productOrder);
            runtimePolicy = Map.copyOf(runtimePolicy);
        }
    }

    record ProductResult(
        String product,
        String version,
        String image,
        String storageMode,
        MatchedS3Curve.CurveResult curve,
        ContainerResources resources,
        Map<String, PhaseResources> phaseResources,
        Map<String, Object> threadCensus,
        Map<String, Object> representation,
        ProductCleanup logicalCleanup) {
        ProductResult {
            phaseResources = Map.copyOf(phaseResources);
            threadCensus = Map.copyOf(threadCensus);
            representation = Map.copyOf(representation);
        }
    }

    record ProductCleanup(
        boolean requested,
        long createdObjects,
        long successfulDeletes,
        long sampledNotFoundChecks,
        long retries,
        long failures,
        long authoritativeObjectsAfterCleanup) {

        static ProductCleanup notRequested(long createdObjects) {
            return new ProductCleanup(
                false, createdObjects, 0, 0, 0, 0, createdObjects);
        }

        static ProductCleanup completed(
                MatchedS3Curve.LogicalCleanup cleanup,
                long authoritativeObjectsAfterCleanup) {
            return new ProductCleanup(true, cleanup.createdObjects(),
                cleanup.successfulDeletes(), cleanup.sampledNotFoundChecks(),
                cleanup.retries(), cleanup.failures(), authoritativeObjectsAfterCleanup);
        }
    }


    private record MagratheaRepresentation(
        long references,
        long manifests,
        long payloads,
        long storedObjectIndexFiles,
        long pendingMarkers,
        long temporaryFiles,
        long convergenceMillis,
        boolean retirementEnabled,
        long retirementWorkerThreads,
        long retainedObsoleteGenerations) {
        MagratheaRepresentation withConvergence(long elapsedMillis) {
            return new MagratheaRepresentation(
                references, manifests, payloads, storedObjectIndexFiles,
                pendingMarkers, temporaryFiles, elapsedMillis,
                retirementEnabled, retirementWorkerThreads,
                retainedObsoleteGenerations);
        }

        Map<String, Object> toMap() {
            Map<String, Object> representation = new LinkedHashMap<>();
            representation.put("latestReferences", references);
            representation.put("manifests", manifests);
            representation.put("wholeObjectPayloads", payloads);
            representation.put("storedObjectIndexFiles", storedObjectIndexFiles);
            representation.put("pendingMarkers", pendingMarkers);
            representation.put("temporaryFiles", temporaryFiles);
            representation.put("convergenceMillisAfterMeasuredPhases", convergenceMillis);
            representation.put("retirementEnabled", retirementEnabled);
            representation.put("retirementWorkerThreadsObserved", retirementWorkerThreads);
            representation.put("retainedObsoleteGenerations", retainedObsoleteGenerations);
            representation.put("replicationFactor", 1);
            representation.put("erasureCodingEnabled", false);
            return Map.copyOf(representation);
        }
    }

    record HostInterference(
        int samples,
        int foreignCpuActiveSamples,
        List<InterferenceSample> detailed,
        Path artifact) {
    }

    /** One sampler observation: when it happened and which foreign processes were CPU-active. */
    record InterferenceSample(long epochMillis, List<String> processes) {
        InterferenceSample {
            processes = List.copyOf(processes);
        }
    }

    private record MinioRepresentation(
        long objectMetadataFiles,
        long payloadPartFiles,
        long temporaryFiles,
        int pools,
        int drivesPerSet,
        int standardParity,
        boolean standalone) {
        Map<String, Object> toMap() {
            return Map.of(
                "objectMetadataFiles", objectMetadataFiles,
                "payloadPartFiles", payloadPartFiles,
                "temporaryFiles", temporaryFiles,
                "versioningEnabled", false,
                "pools", pools,
                "drivesPerSet", drivesPerSet,
                "standardParity", standardParity,
                "standalone", standalone);
        }
    }

    record ContainerResources(
        long maximumMemoryBytes,
        double maximumCpuPercent,
        int maximumPids,
        int samples,
        boolean oomKilled,
        int restartCount,
        long nanoCpus,
        long memoryLimitBytes,
        long pidsLimit) {
    }

    private static final class CompositePhaseObserver implements MatchedS3Curve.PhaseObserver {
        private final MatchedS3Curve.PhaseObserver resources;
        private final MatchedS3Curve.PhaseObserver diagnostic;

        private CompositePhaseObserver(
                MatchedS3Curve.PhaseObserver resources,
                MatchedS3Curve.PhaseObserver diagnostic) {
            this.resources = resources;
            this.diagnostic = diagnostic;
        }

        @Override
        public void before(String phaseId) throws Exception {
            resources.before(phaseId);
            diagnostic.before(phaseId);
        }

        @Override
        public void after(String phaseId) throws Exception {
            resources.after(phaseId);
            diagnostic.after(phaseId);
        }

        @Override
        public void afterWarmup() throws Exception {
            diagnostic.afterWarmup();
        }
    }

    private static final class JvmThreadCensus implements MatchedS3Curve.PhaseObserver {
        private static final String DUMP_MARKER = "Full thread dump OpenJDK";
        private static final int CONFIGURED_ASYNC_FILE_WORKERS = 16;
        private static final List<String> FORBIDDEN_THREAD_TOKENS = List.of(
            "storage-artifact-retirer", "storage-artifact-retirement-retry",
            "s3-audit-writer", "latest-reference", "bounded-ec-reconstruction",
            "cluster-anti-entropy", "cluster-ec-shard-healing",
            "cluster-repair-scheduler");
        private final String container;
        private final long hostPid;
        private final Map<String, Map<String, Object>> snapshots = new LinkedHashMap<>();

        private JvmThreadCensus(String container) throws Exception {
            this.container = container;
            this.hostPid = Long.parseLong(command(List.of("docker", "inspect", "--format",
                "{{.State.Pid}}", container), Duration.ofSeconds(10)).trim());
            require(hostPid > 0, "thread census container has no host PID");
        }

        @Override
        public void before(String phaseId) {
            // Thread dumps are deliberately excluded from measured phase boundaries.
        }

        @Override
        public void after(String phaseId) throws Exception {
            capture("post-" + phaseId);
        }

        @Override
        public void afterWarmup() throws Exception {
            capture("post-warmup");
        }

        private void capture(String label) throws Exception {
            require(!snapshots.containsKey(label), "duplicate JVM thread census: " + label);
            String before = containerLogs();
            int previousDumps = occurrences(before, DUMP_MARKER);
            command(List.of("docker", "kill", "--signal=QUIT", container),
                Duration.ofSeconds(10), true, "cannot request JVM thread dump");
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            String latestDump = "";
            while (System.nanoTime() < deadline) {
                String logs = containerLogs();
                if (occurrences(logs, DUMP_MARKER) > previousDumps) {
                    int start = logs.lastIndexOf(DUMP_MARKER);
                    latestDump = logs.substring(start);
                    if (latestDump.contains("  class space")) {
                        break;
                    }
                }
                Thread.sleep(50);
            }
            require(latestDump.contains("  class space"),
                "JVM thread dump did not complete: " + label);
            snapshots.put(label, summarize(label, latestDump, operatingSystemTasks()));
            Thread.sleep(100);
        }

        private Map<String, Object> result(int maximumOperatingSystemTasks) {
            int expected = 2 + MatchedS3Curve.PUT_ONLY_REPETITIONS
                * MatchedS3Curve.CONCURRENCY.size();
            require(snapshots.size() == expected,
                "unexpected JVM thread census count: " + snapshots.size());
            int maximumDumpThreads = snapshots.values().stream()
                .mapToInt(snapshot -> (int) snapshot.get("dumpThreads"))
                .max().orElse(0);
            int maximumSnapshotTasks = snapshots.values().stream()
                .mapToInt(snapshot -> (int) snapshot.get("operatingSystemTasks"))
                .max().orElse(0);
            Set<String> forbidden = snapshots.values().stream()
                .flatMap(snapshot -> ((List<Map<String, Object>>) snapshot.get("threads")).stream())
                .map(thread -> (String) thread.get("name"))
                .filter(JvmThreadCensus::forbidden)
                .collect(java.util.stream.Collectors.toCollection(java.util.TreeSet::new));
            require(forbidden.isEmpty(), "forbidden application executor threads: " + forbidden);
            Map<String, Integer> startupFamilies = familyCounts(
                snapshots.get("idle-after-startup"));
            Map<String, Integer> postWarmupFamilies = familyCounts(
                snapshots.get("post-warmup"));
            Map<String, Integer> maximumFamilies = new TreeMap<>();
            Map<String, Integer> maximumMeasuredFamilies = new TreeMap<>();
            Map<String, String> firstObserved = new TreeMap<>();
            snapshots.forEach((label, snapshot) -> familyCounts(snapshot).forEach((family, count) -> {
                maximumFamilies.merge(family, count, Math::max);
                if (label.startsWith("post-r")) {
                    maximumMeasuredFamilies.merge(family, count, Math::max);
                }
                if (count > 0) {
                    firstObserved.putIfAbsent(family, label);
                }
            }));
            Map<String, Integer> growthFromStartup = growth(
                startupFamilies, maximumFamilies);
            Map<String, Integer> growthFromPostWarmup = growth(
                postWarmupFamilies, maximumMeasuredFamilies);
            int maximumAsyncFileWorkers = maximumFamilies.getOrDefault(
                "storage-async-file", 0);
            Map<String, Object> topologyChecks = new LinkedHashMap<>();
            topologyChecks.put("defaultReactorParallelAbsent",
                maximumFamilies.getOrDefault("reactor-parallel", 0) == 0);
            topologyChecks.put("springSchedulingAbsent",
                maximumFamilies.getOrDefault("spring-scheduling", 0) == 0);
            topologyChecks.put("defaultJdkAsyncFileWorkersDidNotGrowAfterWarmup",
                growthFromPostWarmup.getOrDefault(
                    "jdk-default-asynchronous-file-channel", 0) == 0);
            topologyChecks.put("sharedAsyncFileWorkersWithinConfiguredBound",
                maximumAsyncFileWorkers > 0
                    && maximumAsyncFileWorkers <= CONFIGURED_ASYNC_FILE_WORKERS);
            topologyChecks.put("oneRequestDeadlineTimer",
                maximumFamilies.getOrDefault("s3-request-deadline", 0) == 1);
            topologyChecks.put("boundedElasticDidNotGrowAfterWarmup",
                growthFromPostWarmup.getOrDefault(
                    "reactor-bounded-elastic", 0) == 0);
            require((boolean) topologyChecks.get("defaultReactorParallelAbsent"),
                "default Reactor parallel workers were activated");
            require((boolean) topologyChecks.get("springSchedulingAbsent"),
                "Spring maintenance scheduler was activated");
            require((boolean) topologyChecks.get(
                    "defaultJdkAsyncFileWorkersDidNotGrowAfterWarmup"),
                "PUT phases grew default JDK asynchronous-file workers after warm-up");
            require((boolean) topologyChecks.get(
                    "sharedAsyncFileWorkersWithinConfiguredBound"),
                "shared asynchronous-file workers exceeded the configured bound");
            require((boolean) topologyChecks.get("oneRequestDeadlineTimer"),
                "request deadline timer count differs from one");
            require((boolean) topologyChecks.get(
                    "boundedElasticDidNotGrowAfterWarmup"),
                "PUT phases grew Reactor bounded-elastic after warm-up");
            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("requested", true);
            evidence.put("captureTiming", "startup idle, post-warm-up baseline, and after each measured phase; outside elapsed throughput");
            evidence.put("rawThreadDumpsRetained", false);
            evidence.put("snapshots", new TreeMap<>(snapshots));
            evidence.put("snapshotCount", snapshots.size());
            evidence.put("maximumDumpThreads", maximumDumpThreads);
            evidence.put("maximumSnapshotOperatingSystemTasks", maximumSnapshotTasks);
            evidence.put("maximumContainerOperatingSystemTasks", maximumOperatingSystemTasks);
            evidence.put("configuredAsyncFileWorkers", CONFIGURED_ASYNC_FILE_WORKERS);
            evidence.put("configuredAsyncFileQueueCapacity", 256);
            evidence.put("idleFamilyCounts", startupFamilies);
            evidence.put("postWarmupFamilyCounts", postWarmupFamilies);
            evidence.put("maximumFamilyCounts", maximumFamilies);
            evidence.put("maximumMeasuredPhaseFamilyCounts", maximumMeasuredFamilies);
            evidence.put("growthFromIdleByFamily", growthFromStartup);
            evidence.put("growthFromPostWarmupByFamily", growthFromPostWarmup);
            evidence.put("firstObservedSnapshotByFamily", firstObserved);
            evidence.put("topologyChecks", topologyChecks);
            evidence.put("forbiddenApplicationExecutorThreads", forbidden);
            return Map.copyOf(evidence);
        }

        private static Map<String, Integer> growth(
                Map<String, Integer> baseline,
                Map<String, Integer> maximum) {
            Map<String, Integer> growth = new TreeMap<>();
            Set<String> families = new java.util.TreeSet<>(baseline.keySet());
            families.addAll(maximum.keySet());
            families.forEach(family -> growth.put(family, Math.max(0,
                maximum.getOrDefault(family, 0)
                    - baseline.getOrDefault(family, 0))));
            return growth;
        }

        @SuppressWarnings("unchecked")
        private static Map<String, Integer> familyCounts(Map<String, Object> snapshot) {
            require(snapshot != null, "missing JVM thread census baseline snapshot");
            return (Map<String, Integer>) snapshot.get("familyCounts");
        }

        private Map<String, Object> summarize(
                String label, String dump, int operatingSystemTasks) {
            String[] lines = dump.split("\\R");
            List<Map<String, Object>> threads = new ArrayList<>();
            Map<String, Integer> families = new TreeMap<>();
            for (int index = 0; index < lines.length; index++) {
                String line = lines[index];
                if (!line.startsWith("\"")) {
                    continue;
                }
                int closingQuote = line.indexOf('\"', 1);
                if (closingQuote <= 1) {
                    continue;
                }
                String name = line.substring(1, closingQuote);
                String header = line.substring(closingQuote + 1);
                StringBuilder block = new StringBuilder();
                String topFrame = "";
                int cursor = index + 1;
                while (cursor < lines.length && !lines[cursor].startsWith("\"")
                        && !lines[cursor].startsWith("JNI global refs:")) {
                    block.append(lines[cursor]).append('\n');
                    if (topFrame.isEmpty() && lines[cursor].trim().startsWith("at ")) {
                        topFrame = lines[cursor].trim().substring(3);
                    }
                    cursor++;
                }
                String family = family(name, block.toString());
                families.merge(family, 1, Integer::sum);
                Map<String, Object> thread = new LinkedHashMap<>();
                thread.put("name", name);
                thread.put("daemonState", header.contains(" daemon ") ? "daemon"
                    : header.contains(" #") ? "non-daemon" : "vm-internal");
                thread.put("family", family);
                thread.put("topJavaFrame", topFrame);
                threads.add(Map.copyOf(thread));
                index = cursor - 1;
            }
            threads.sort(Comparator.comparing(thread -> (String) thread.get("name")));
            require(!threads.isEmpty(), "JVM thread dump contained no threads: " + label);
            Map<String, Object> snapshot = new LinkedHashMap<>();
            snapshot.put("label", label);
            snapshot.put("operatingSystemTasks", operatingSystemTasks);
            snapshot.put("dumpThreads", threads.size());
            snapshot.put("familyCounts", families);
            snapshot.put("threads", List.copyOf(threads));
            return Map.copyOf(snapshot);
        }

        private String containerLogs() throws Exception {
            return command(List.of("docker", "logs", container),
                Duration.ofSeconds(20), true, "cannot read JVM thread dump");
        }

        private int operatingSystemTasks() throws IOException {
            try (var tasks = Files.list(Path.of("/proc", Long.toString(hostPid), "task"))) {
                return Math.toIntExact(tasks.count());
            }
        }

        private static int occurrences(String value, String token) {
            int count = 0;
            int offset = 0;
            while ((offset = value.indexOf(token, offset)) >= 0) {
                count++;
                offset += token.length();
            }
            return count;
        }

        private static boolean forbidden(String name) {
            String normalized = name.toLowerCase(Locale.ROOT);
            return FORBIDDEN_THREAD_TOKENS.stream().anyMatch(normalized::contains);
        }

        private static String family(String name, String block) {
            String normalized = name.toLowerCase(Locale.ROOT);
            if (forbidden(name)) {
                return "forbidden-application-executor";
            }
            if (normalized.startsWith("storage-async-file-")) {
                return "storage-async-file";
            }
            if (normalized.startsWith("s3-request-deadline-")) {
                return "s3-request-deadline";
            }
            if (normalized.startsWith("storage-file-reader-")) {
                return "storage-file-reader";
            }
            if (normalized.matches("thread-\\d+")) {
                return "jdk-default-asynchronous-file-channel";
            }
            if (normalized.startsWith("boundedelastic-")) {
                return "reactor-bounded-elastic";
            }
            if (normalized.startsWith("reactor-http-")
                    || normalized.startsWith("reactor-tcp-")
                    || normalized.contains("globaleventexecutor")
                    || normalized.contains("eventloop")) {
                return "reactor-netty";
            }
            if (block.contains("sun.nio.ch.EPollPort")
                    || block.contains("AsynchronousChannelGroupImpl")
                    || block.contains("UnixAsynchronous")) {
                return "jdk-asynchronous-file-channel";
            }
            if (normalized.startsWith("gc thread") || normalized.startsWith("g1 ")
                    || normalized.startsWith("g1-") || normalized.startsWith("g1 conc")
                    || normalized.startsWith("g1 refine")) {
                return "jvm-gc";
            }
            if (normalized.contains("compilerthread") || normalized.equals("sweeper thread")) {
                return "jvm-jit";
            }
            if (normalized.startsWith("forkjoinpool")) {
                return "fork-join-common-pool";
            }
            if (normalized.startsWith("parallel-")) {
                return "reactor-parallel";
            }
            if (normalized.startsWith("scheduling-")) {
                return "spring-scheduling";
            }
            if (Set.of("main", "reference handler", "finalizer", "signal dispatcher",
                    "service thread", "monitor deflation thread", "notification thread",
                    "common-cleaner", "attach listener", "vm thread",
                    "vm periodic task thread").contains(normalized)) {
                return "jvm-service";
            }
            return "application-or-library";
        }
    }

    record PhaseResources(
        long elapsedMillis,
        long cpuUsageMicros,
        long cpuThrottledMicros,
        long throttledPeriods,
        long blockReadBytes,
        long blockWriteBytes,
        long blockReadOperations,
        long blockWriteOperations,
        long memoryBytesBefore,
        long memoryBytesAfter,
        int pidsBefore,
        int pidsAfter,
        int pidsMaximum,
        long startedAtEpochMillis,
        long endedAtEpochMillis) {
    }

    private static final class CgroupPhaseObserver implements MatchedS3Curve.PhaseObserver {
        private final Path cgroup;
        private final Map<String, CgroupSnapshot> starts = new LinkedHashMap<>();
        private final Map<String, PhaseResources> results = new LinkedHashMap<>();
        private final AtomicBoolean samplingPids = new AtomicBoolean();
        private final AtomicInteger phaseMaximumPids = new AtomicInteger();
        private Thread pidSampler;

        private CgroupPhaseObserver(String container) throws Exception {
            long pid = Long.parseLong(command(List.of("docker", "inspect", "--format",
                "{{.State.Pid}}", container), Duration.ofSeconds(10)).trim());
            require(pid > 0, "container has no host PID for cgroup telemetry");
            String membership = Files.readAllLines(Path.of("/proc", Long.toString(pid), "cgroup"))
                .stream()
                .filter(line -> line.startsWith("0::"))
                .map(line -> line.substring(3))
                .findFirst()
                .orElseThrow(() -> new AssertionError("container has no cgroup-v2 membership"));
            this.cgroup = Path.of("/sys/fs/cgroup")
                .resolve(membership.replaceFirst("^/", ""));
            require(Files.isRegularFile(cgroup.resolve("cpu.stat"))
                    && Files.isRegularFile(cgroup.resolve("io.stat")),
                "container cgroup telemetry files are unavailable");
        }

        @Override
        public void before(String phaseId) throws Exception {
            require(!starts.containsKey(phaseId) && !results.containsKey(phaseId),
                "duplicate phase resource boundary: " + phaseId);
            CgroupSnapshot before = snapshot();
            starts.put(phaseId, before);
            startPidSampling(before.pids());
        }

        @Override
        public void after(String phaseId) throws Exception {
            stopPidSampling();
            CgroupSnapshot before = starts.remove(phaseId);
            require(before != null, "phase resource start is missing: " + phaseId);
            CgroupSnapshot after = snapshot();
            phaseMaximumPids.accumulateAndGet(after.pids(), Math::max);
            results.put(phaseId, new PhaseResources(
                TimeUnit.NANOSECONDS.toMillis(after.nanoTime() - before.nanoTime()),
                delta(after.cpuUsageMicros(), before.cpuUsageMicros(), "CPU use"),
                delta(after.cpuThrottledMicros(), before.cpuThrottledMicros(),
                    "CPU throttling"),
                delta(after.throttledPeriods(), before.throttledPeriods(),
                    "CPU throttled periods"),
                delta(after.blockReadBytes(), before.blockReadBytes(), "block read bytes"),
                delta(after.blockWriteBytes(), before.blockWriteBytes(), "block write bytes"),
                delta(after.blockReadOperations(), before.blockReadOperations(),
                    "block read operations"),
                delta(after.blockWriteOperations(), before.blockWriteOperations(),
                    "block write operations"),
                before.memoryBytes(), after.memoryBytes(), before.pids(), after.pids(),
                phaseMaximumPids.get(),
                before.epochMillis(), after.epochMillis()));
        }

        Map<String, PhaseResources> results() {
            require(starts.isEmpty(), "unclosed phase resource boundary");
            require(!samplingPids.get(), "PID sampler remained active");
            return Map.copyOf(results);
        }

        private void startPidSampling(int initial) {
            require(samplingPids.compareAndSet(false, true),
                "PID sampler was already active");
            phaseMaximumPids.set(initial);
            pidSampler = new Thread(() -> {
                while (samplingPids.get()) {
                    try {
                        int current = Integer.parseInt(
                            Files.readString(cgroup.resolve("pids.current")).trim());
                        phaseMaximumPids.accumulateAndGet(current, Math::max);
                        Thread.sleep(20);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        return;
                    } catch (Exception ignored) {
                        // The boundary snapshot remains authoritative if a sample is missed.
                    }
                }
            }, "matched-phase-pid-sampler");
            pidSampler.setDaemon(true);
            pidSampler.start();
        }

        private void stopPidSampling() throws InterruptedException {
            samplingPids.set(false);
            if (pidSampler != null) {
                pidSampler.join(2_000);
                require(!pidSampler.isAlive(), "PID sampler did not terminate");
                pidSampler = null;
            }
        }

        private CgroupSnapshot snapshot() throws IOException {
            Map<String, Long> cpu = keyValues(Files.readAllLines(cgroup.resolve("cpu.stat")), 0);
            Map<String, Long> io = keyValues(Files.readAllLines(cgroup.resolve("io.stat")), 1);
            return new CgroupSnapshot(
                System.nanoTime(),
                System.currentTimeMillis(),
                cpu.getOrDefault("usage_usec", 0L),
                cpu.getOrDefault("throttled_usec", 0L),
                cpu.getOrDefault("nr_throttled", 0L),
                io.getOrDefault("rbytes", 0L),
                io.getOrDefault("wbytes", 0L),
                io.getOrDefault("rios", 0L),
                io.getOrDefault("wios", 0L),
                Long.parseLong(Files.readString(cgroup.resolve("memory.current")).trim()),
                Integer.parseInt(Files.readString(cgroup.resolve("pids.current")).trim()));
        }

        private static Map<String, Long> keyValues(List<String> lines, int skippedFields) {
            Map<String, Long> totals = new LinkedHashMap<>();
            for (String line : lines) {
                String[] fields = line.trim().split("\\s+");
                for (int index = skippedFields; index < fields.length; index++) {
                    int equals = fields[index].indexOf('=');
                    if (equals > 0) {
                        String key = fields[index].substring(0, equals);
                        long value = Long.parseLong(fields[index].substring(equals + 1));
                        totals.merge(key, value, Long::sum);
                    } else if (skippedFields == 0 && index + 1 < fields.length) {
                        totals.merge(fields[index], Long.parseLong(fields[++index]), Long::sum);
                    }
                }
            }
            return totals;
        }

        private static long delta(long after, long before, String field) {
            require(after >= before, field + " counter moved backwards");
            return after - before;
        }
    }

    private record CgroupSnapshot(
        long nanoTime,
        long epochMillis,
        long cpuUsageMicros,
        long cpuThrottledMicros,
        long throttledPeriods,
        long blockReadBytes,
        long blockWriteBytes,
        long blockReadOperations,
        long blockWriteOperations,
        long memoryBytes,
        int pids) {
    }

    private static final class ContainerSampler {
        private final String container;
        private final AtomicBoolean sampling = new AtomicBoolean();
        private final AtomicBoolean alive = new AtomicBoolean(true);
        private final AtomicLong maximumMemory = new AtomicLong();
        private final AtomicLong maximumCpuBits = new AtomicLong(Double.doubleToLongBits(0));
        private final AtomicInteger maximumPids = new AtomicInteger();
        private final AtomicInteger samples = new AtomicInteger();
        private Thread thread;

        private ContainerSampler(String container) {
            this.container = container;
        }

        void start() {
            sampling.set(true);
            thread = new Thread(this::sampleLoop, "matched-container-sampler-" + container);
            thread.setDaemon(true);
            thread.start();
        }

        boolean alive() {
            return alive.get();
        }

        void stop() {
            sampling.set(false);
            if (thread != null) {
                try {
                    thread.join(5_000);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        private void sampleLoop() {
            while (sampling.get()) {
                try {
                    String output = command(List.of("docker", "stats", "--no-stream",
                        "--format", "{{.CPUPerc}}|{{.MemUsage}}|{{.PIDs}}", container),
                        Duration.ofSeconds(5)).trim();
                    String[] fields = output.split("\\|");
                    if (fields.length == 3) {
                        double cpu = Double.parseDouble(fields[0].replace("%", "").trim());
                        long memory = parseBytes(fields[1].split("/")[0]);
                        int pids = Integer.parseInt(fields[2].trim());
                        maximumMemory.accumulateAndGet(memory, Math::max);
                        updateMaximumCpu(cpu);
                        maximumPids.accumulateAndGet(pids, Math::max);
                        samples.incrementAndGet();
                    }
                    alive.set(containerRunning(container));
                    Thread.sleep(250);
                } catch (Exception failure) {
                    alive.set(containerRunning(container));
                    try {
                        Thread.sleep(250);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        }

        private void updateMaximumCpu(double value) {
            long current;
            do {
                current = maximumCpuBits.get();
                if (Double.longBitsToDouble(current) >= value) {
                    return;
                }
            } while (!maximumCpuBits.compareAndSet(
                current, Double.doubleToLongBits(value)));
        }

        ContainerResources result(String name, boolean unboundedResources) throws Exception {
            String inspect = command(List.of("docker", "inspect", "--format",
                "{{.State.OOMKilled}}|{{.RestartCount}}|{{.HostConfig.NanoCpus}}|"
                    + "{{.HostConfig.Memory}}|{{.HostConfig.PidsLimit}}", name),
                Duration.ofSeconds(10)).trim();
            String[] fields = inspect.split("\\|");
            require(fields.length == 5, "unexpected Docker resource inspection");
            long nanoCpus = Long.parseLong(fields[2]);
            long memory = Long.parseLong(fields[3]);
            long pids = fields[4].startsWith("<") ? 0 : Long.parseLong(fields[4]);
            if (unboundedResources) {
                require(nanoCpus == 0, "Docker CPU limit remained active");
                require(memory == 0, "Docker memory limit remained active");
                require(pids == 0, "Docker PID limit remained active");
            } else {
                require(nanoCpus == CPUS * 1_000_000_000L, "Docker CPU limit mismatch");
                require(memory == MEMORY_BYTES, "Docker memory limit mismatch");
                require(pids == PIDS, "Docker PID limit mismatch");
            }
            return new ContainerResources(maximumMemory.get(),
                Double.longBitsToDouble(maximumCpuBits.get()), maximumPids.get(), samples.get(),
                Boolean.parseBoolean(fields[0]), Integer.parseInt(fields[1]),
                nanoCpus, memory, pids);
        }
    }
}
