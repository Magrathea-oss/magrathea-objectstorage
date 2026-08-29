package com.example.magrathea.s3api.cucumber.matchedminio;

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
    static final String DISCLAIMER = "One paired cache-hot loopback observation only; not statistical "
        + "parity, saturation, cold-media evidence, production sizing, or a general competitive claim";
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

    private static Result run() throws Exception {
        require(command(List.of("git", "status", "--porcelain"), Duration.ofSeconds(10)).isBlank(),
            "matched comparison requires a clean source tree");
        require(command(List.of("docker", "info", "--format", "{{.ServerVersion}}"),
            Duration.ofSeconds(20)).trim().length() > 0, "Docker daemon unavailable");
        pullIfMissing(MINIO_IMAGE);
        pullIfMissing(JAVA_IMAGE);

        Path projectRoot = projectRoot();
        Path resultDirectory = projectRoot.resolve(
            "s3-reactive-api-adapter/target/ka6/results/" + MODE);
        Path runtimeRoot = projectRoot.resolve(
            "s3-reactive-api-adapter/target/ka6/runtime/" + MODE);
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
        String requestedOrder = System.getProperty(
            "matched.product.order", "magrathea-first").trim().toLowerCase(Locale.ROOT);
        require(requestedOrder.equals("magrathea-first")
                || requestedOrder.equals("minio-first"),
            "matched.product.order must be magrathea-first or minio-first");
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
                    uid, gid, accessKey, secretKey);
                deleteRecursively(minioRoot);
                magrathea = runMagrathea(projectRoot, resultDirectory, magRoot, port,
                    uid, gid, accessKey, secretKey);
                deleteRecursively(magRoot);
            } else {
                magrathea = runMagrathea(projectRoot, resultDirectory, magRoot, port,
                    uid, gid, accessKey, secretKey);
                deleteRecursively(magRoot);
                minio = runMinio(resultDirectory, minioRoot, port,
                    uid, gid, accessKey, secretKey);
                deleteRecursively(minioRoot);
            }

            require(!Files.exists(runtimeRoot.resolve("magrathea")),
                "Magrathea comparison root survived cleanup");
            require(!Files.exists(runtimeRoot.resolve("minio")),
                "MinIO comparison root survived cleanup");
            deleteRecursively(runtimeRoot);
            require(!Files.exists(runtimeRoot),
                "comparison runtime credentials or roots survived cleanup");

            List<PhaseComparison> comparisons = compare(magrathea.curve(), minio.curve());
            Result result = new Result(resultDirectory, revision, productOrder,
                magrathea, minio, comparisons, true);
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
            String secretKey) throws Exception {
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
        String maintenanceName = name + "-maintenance";
        Path log = resultDirectory.resolve("magrathea.log");
        Path maintenanceLog = resultDirectory.resolve("magrathea-maintenance.log");
        List<String> docker = containerPrefix(name, uid, gid, root);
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
            "java", "-Xms128m", "-Xmx512m", "-XX:ActiveProcessorCount=4"));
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
            "--storage.engine.filesystem.read-threads=4",
            "--storage.engine.filesystem.read-queue-capacity=128",
            "--storage.health.enabled=false",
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
            "--s3.security.allow-rules[2].key-prefix=perf/"));

        runDetached(docker, "cannot start matched Magrathea container");
        ContainerSampler sampler = new ContainerSampler(name);
        sampler.start();
        try {
            awaitContainerLog(name, "Netty started on port " + port, Duration.ofSeconds(90));
            CgroupPhaseObserver phaseResources = new CgroupPhaseObserver(name);
            MatchedS3Curve.CurveResult curve = MatchedS3Curve.run(
                new MatchedS3Curve.Target(URI.create("http://127.0.0.1:" + port),
                    accessKey, secretKey, "PLAIN", true), sampler::alive, phaseResources);
            sampler.stop();
            ContainerResources resources = sampler.result(name);
            copyContainerLog(name, log);
            String childLog = Files.readString(log);
            String version = between(childLog, " using Java ", " with PID ");
            require(!childLog.contains(accessKey) && !childLog.contains(secretKey),
                "Magrathea credentials leaked to log");
            require(Files.isRegularFile(audit) && Files.size(audit) > 0,
                "Magrathea produced no security audit");

            // No maintenance runs during timed phases. Restart the same exact source and root
            // afterward with an explicit finite calendar budget, then measure convergence.
            removeContainer(name);
            List<String> maintenance = new ArrayList<>(docker);
            int nameOption = maintenance.indexOf("--name");
            require(nameOption >= 0 && nameOption + 1 < maintenance.size(),
                "matched container command has no name option");
            maintenance.set(nameOption + 1, maintenanceName);
            int healthOption = maintenance.indexOf("--storage.health.enabled=false");
            require(healthOption >= 0, "foreground command did not disable maintenance");
            maintenance.set(healthOption, "--storage.health.enabled=true");
            maintenance.add("--storage.health.cron=*/1 * * * * *");
            maintenance.add("--storage.health.jitter=0s");
            maintenance.add("--storage.health.maximum-records=4096");
            maintenance.add("--storage.health.maximum-cycle-duration=60s");
            runDetached(maintenance, "cannot start post-phase Magrathea maintenance container");
            awaitContainerLog(maintenanceName, "Netty started on port " + port,
                Duration.ofSeconds(90));
            long convergenceMillis = awaitMagratheaConvergence(data, Duration.ofMinutes(5));
            MagratheaRepresentation representation = inspectMagrathea(data, convergenceMillis);
            copyContainerLog(maintenanceName, maintenanceLog);
            require(!Files.readString(maintenanceLog).contains(accessKey)
                    && !Files.readString(maintenanceLog).contains(secretKey),
                "Magrathea maintenance log leaked credentials");
            removeContainer(maintenanceName);
            return new ProductResult("MAGRATHEA", version.trim(), JAVA_IMAGE,
                "PLAIN", curve, resources, phaseResources.results(), representation.toMap());
        } finally {
            sampler.stop();
            removeContainer(name);
            removeContainer(maintenanceName);
        }
    }

    private static ProductResult runMinio(
            Path resultDirectory,
            Path root,
            int port,
            int uid,
            int gid,
            String accessKey,
            String secretKey) throws Exception {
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
                {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject"],"Resource":["arn:aws:s3:::%s/*"]}
              ]
            }
            """.formatted(MatchedS3Curve.BUCKET, MatchedS3Curve.BUCKET));
        String name = "minio-matched-performance";
        Path log = resultDirectory.resolve("minio.log");
        List<String> docker = containerPrefix(name, uid, gid, root);
        docker.addAll(List.of(
            "-e", "MINIO_ROOT_USER=" + rootAccess,
            "-e", "MINIO_ROOT_PASSWORD=" + rootSecret,
            "-e", "MINIO_BROWSER=off",
            "-e", "MINIO_CI_CD=1",
            "-e", "MINIO_STORAGE_CLASS_STANDARD=EC:0",
            "-e", "MINIO_STORAGE_CLASS_RRS=EC:0",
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
            MatchedS3Curve.CurveResult curve = MatchedS3Curve.run(
                new MatchedS3Curve.Target(URI.create("http://127.0.0.1:" + port),
                    accessKey, secretKey, "STANDARD", false), sampler::alive, phaseResources);
            String adminInfo = minioClient(name, List.of(
                "admin", "info", "--json", "local"), true);
            Files.writeString(resultDirectory.resolve("minio-admin-info.json"), adminInfo);
            MinioRepresentation representation = inspectMinio(root.resolve("data"), adminInfo);
            sampler.stop();
            ContainerResources resources = sampler.result(name);
            copyContainerLog(name, log);
            String childLog = Files.readString(log);
            String version = lineValue(childLog, "Version: ");
            require(!childLog.contains(accessKey) && !childLog.contains(secretKey)
                    && !childLog.contains(rootAccess) && !childLog.contains(rootSecret),
                "MinIO credentials leaked to log");
            return new ProductResult("MINIO", version.trim(), MINIO_IMAGE,
                "STANDARD-single-drive-EC0", curve, resources,
                phaseResources.results(), representation.toMap());
        } finally {
            sampler.stop();
            copyContainerLog(name, log);
            removeContainer(name);
        }
    }

    private static List<String> containerPrefix(
            String name, int uid, int gid, Path root) {
        return new ArrayList<>(List.of(
            "docker", "run", "-d", "--rm", "--name", name,
            "--network", "host",
            "--cpus", Integer.toString(CPUS),
            "--memory", Long.toString(MEMORY_BYTES),
            "--memory-swap", Long.toString(MEMORY_BYTES),
            "--pids-limit", Integer.toString(PIDS),
            "--user", uid + ":" + gid,
            "--read-only", "--tmpfs", "/tmp:rw,exec,size=134217728",
            "-e", "HOME=/tmp", "-v", root.toAbsolutePath() + ":/bench:rw"));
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
                MagratheaRepresentation representation = inspectMagrathea(root, 0);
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
        throw new AssertionError("Magrathea physical retirement did not converge");
    }

    private static MagratheaRepresentation inspectMagrathea(Path root, long convergenceMillis)
            throws IOException {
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
            pending, temporary, convergenceMillis);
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

    private static long count(
            Path root, java.util.function.Predicate<Path> predicate) throws IOException {
        if (!Files.exists(root)) {
            return 0;
        }
        try (var paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile).filter(predicate).count();
        }
    }

    private static List<PhaseComparison> compare(
            MatchedS3Curve.CurveResult magrathea,
            MatchedS3Curve.CurveResult minio) {
        Map<String, MatchedS3Curve.PhaseResult> mag = magrathea.byPhaseId();
        Map<String, MatchedS3Curve.PhaseResult> min = minio.byPhaseId();
        require(mag.keySet().equals(min.keySet()), "product phase identities differ");
        return mag.keySet().stream().sorted().map(id -> {
            var left = mag.get(id);
            var right = min.get(id);
            return new PhaseComparison(id, left.operation().name(), left.repetition(),
                left.concurrency(), left.mibPerSecond(), right.mibPerSecond(),
                right.mibPerSecond() / left.mibPerSecond(), left.p99Millis(),
                right.p99Millis(), right.p99Millis() == 0 ? 0
                    : (double) left.p99Millis() / right.p99Millis());
        }).toList();
    }

    private static void writeEvidence(
            Result result, FileStore fileStore, String accessKey, String secretKey)
            throws Exception {
        require(!Boolean.getBoolean("matched.magrathea.jfr"),
            "diagnostic JFR runs are profiling-only and cannot publish comparison evidence");
        Path directory = result.resultDirectory();
        Map<String, Object> manifest = new LinkedHashMap<>();
        manifest.put("schemaVersion", 2);
        manifest.put("sourceRevision", result.sourceRevision());
        manifest.put("dirtyTree", false);
        manifest.put("mode", MODE);
        manifest.put("observedAt", Instant.now().toString());
        manifest.put("productOrder", result.productOrder());
        manifest.put("endpoint", "real loopback TCP through sequential host-network containers");
        manifest.put("resourceEnvelope", Map.of(
            "cpus", CPUS, "memoryBytes", MEMORY_BYTES, "pids", PIDS,
            "swapBytes", MEMORY_BYTES));
        manifest.put("workload", Map.of(
            "objectBytes", MatchedS3Curve.OBJECT_BYTES,
            "warmupSeconds", MatchedS3Curve.WARMUP_SECONDS,
            "phaseSeconds", MatchedS3Curve.PHASE_SECONDS,
            "repetitions", MatchedS3Curve.REPETITIONS,
            "concurrency", MatchedS3Curve.CONCURRENCY,
            "model", "closed-loop-no-pacing",
            "phaseIdentity", "operation-repetition-concurrency"));
        manifest.put("filesystem", Map.of(
            "name", fileStore.name(), "type", fileStore.type()));
        manifest.put("host", Map.of(
            "kernel", command(List.of("uname", "-srmo"), Duration.ofSeconds(10)).trim(),
            "dockerVersion", command(List.of("docker", "version", "--format",
                "{{.Server.Version}}"), Duration.ofSeconds(20)).trim(),
            "backgroundContainers", command(List.of("docker", "ps", "--format",
                "{{.Names}}={{.Image}}"), Duration.ofSeconds(20)).lines().sorted().toList()));
        manifest.put("products", Map.of(
            "magrathea", productMap(result.magrathea()),
            "minio", productMap(result.minio())));
        manifest.put("phaseComparisons", result.comparisons().stream()
            .map(MatchedMinioComparisonValidation::comparisonMap).toList());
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
            "credentialValuesRecorded", false));
        manifest.put("scope", Map.of(
            "matched", List.of("host", "filesystem", "container resource envelope",
                "SigV4 credentials", "client", "payloads", "concurrency", "warm-up",
                "phase order", "integrity", "phase cgroup boundaries"),
            "productSpecific", List.of("runtime", "metadata layout", "storage-class token",
                "audit implementation")));
        manifest.put("disclaimer", DISCLAIMER);
        Path resultFile = directory.resolve("result.json");
        Files.writeString(resultFile,
            JSON.writerWithDefaultPrettyPrinter().writeValueAsString(manifest) + "\n");

        String summary = summary(result, sha256Hex(Files.readAllBytes(resultFile)));
        Path summaryFile = directory.resolve("summary.md");
        Files.writeString(summaryFile, summary);
        List<Path> artifacts = List.of(resultFile, summaryFile,
            directory.resolve("magrathea.log"), directory.resolve("minio.log"),
            directory.resolve("minio-admin-info.json"));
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
            + Files.readString(directory.resolve("minio-admin-info.json"));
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

    private static Map<String, Object> comparisonMap(PhaseComparison comparison) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("phaseId", comparison.phaseId());
        map.put("operation", comparison.operation());
        map.put("repetition", comparison.repetition());
        map.put("concurrency", comparison.concurrency());
        map.put("magratheaMibPerSecond", comparison.magratheaMibPerSecond());
        map.put("minioMibPerSecond", comparison.minioMibPerSecond());
        map.put("minioToMagratheaThroughputRatio", comparison.minioToMagratheaThroughputRatio());
        map.put("magratheaP99Millis", comparison.magratheaP99Millis());
        map.put("minioP99Millis", comparison.minioP99Millis());
        map.put("magratheaToMinioP99Ratio", comparison.magratheaToMinioP99Ratio());
        return map;
    }

    private static String summary(Result result, String resultChecksum) {
        StringBuilder table = new StringBuilder();
        table.append("| Phase | Magrathea MiB/s | MinIO MiB/s | MinIO/Magrathea | Magrathea p99 | MinIO p99 |\n")
            .append("|---|---:|---:|---:|---:|---:|\n");
        result.comparisons().stream()
            .sorted(Comparator.comparing(PhaseComparison::phaseId))
            .forEach(row -> table.append("| ").append(row.phaseId()).append(" | ")
                .append(String.format(Locale.ROOT, "%.2f", row.magratheaMibPerSecond())).append(" | ")
                .append(String.format(Locale.ROOT, "%.2f", row.minioMibPerSecond())).append(" | ")
                .append(String.format(Locale.ROOT, "%.3f", row.minioToMagratheaThroughputRatio())).append(" | ")
                .append(row.magratheaP99Millis()).append(" ms | ")
                .append(row.minioP99Millis()).append(" ms |\n"));
        return """
            # Matched Magrathea / MinIO one-MiB observation

            - Result SHA-256: `%s`
            - Source revision: `%s`
            - Product order: `%s`
            - Envelope per server: 4 CPUs / 768 MiB / 512 PIDs; sequential host-network containers
            - Workload: same scoped SigV4 principal, compiled client, payloads, warm-up, phases, and integrity checks
            - Magrathea operations: %,d; MinIO operations: %,d; failures/corruptions: zero

            %s

            %s.
            """.formatted(resultChecksum, result.sourceRevision(), result.productOrder(),
            result.magrathea().curve().successfulOperations(),
            result.minio().curve().successfulOperations(), table, DISCLAIMER);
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
        } catch (Exception failure) {
            return false;
        }
    }

    private static void copyContainerLog(String name, Path destination) {
        try {
            String logs = command(List.of("docker", "logs", name),
                Duration.ofSeconds(20), true, "cannot capture container log");
            Files.writeString(destination, logs);
        } catch (Exception ignored) {
            // Preserve the primary failure; successful paths assert the log later.
        }
    }

    private static void removeContainer(String name) {
        try {
            command(List.of("docker", "rm", "-f", name),
                Duration.ofSeconds(30), false, "cannot remove container");
        } catch (Exception ignored) {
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
        boolean exited = process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
        if (!exited) {
            process.destroyForcibly();
            process.waitFor(5, TimeUnit.SECONDS);
            throw new AssertionError(failureMessage + " (timeout)");
        }
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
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
        List<String> productOrder,
        ProductResult magrathea,
        ProductResult minio,
        List<PhaseComparison> comparisons,
        boolean cleanupComplete) {
        Result {
            productOrder = List.copyOf(productOrder);
            comparisons = List.copyOf(comparisons);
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
        Map<String, Object> representation) {
        ProductResult {
            phaseResources = Map.copyOf(phaseResources);
            representation = Map.copyOf(representation);
        }
    }

    record PhaseComparison(
        String phaseId,
        String operation,
        int repetition,
        int concurrency,
        double magratheaMibPerSecond,
        double minioMibPerSecond,
        double minioToMagratheaThroughputRatio,
        long magratheaP99Millis,
        long minioP99Millis,
        double magratheaToMinioP99Ratio) {
    }

    private record MagratheaRepresentation(
        long references,
        long manifests,
        long payloads,
        long storedObjectIndexFiles,
        long pendingMarkers,
        long temporaryFiles,
        long convergenceMillis) {
        Map<String, Object> toMap() {
            return Map.of(
                "latestReferences", references,
                "manifests", manifests,
                "wholeObjectPayloads", payloads,
                "storedObjectIndexFiles", storedObjectIndexFiles,
                "pendingMarkers", pendingMarkers,
                "temporaryFiles", temporaryFiles,
                "convergenceMillisAfterMeasuredPhases", convergenceMillis,
                "replicationFactor", 1,
                "erasureCodingEnabled", false);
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
        int pidsAfter) {
    }

    private static final class CgroupPhaseObserver implements MatchedS3Curve.PhaseObserver {
        private final Path cgroup;
        private final Map<String, CgroupSnapshot> starts = new LinkedHashMap<>();
        private final Map<String, PhaseResources> results = new LinkedHashMap<>();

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
            starts.put(phaseId, snapshot());
        }

        @Override
        public void after(String phaseId) throws Exception {
            CgroupSnapshot before = starts.remove(phaseId);
            require(before != null, "phase resource start is missing: " + phaseId);
            CgroupSnapshot after = snapshot();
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
                before.memoryBytes(), after.memoryBytes(), before.pids(), after.pids()));
        }

        Map<String, PhaseResources> results() {
            require(starts.isEmpty(), "unclosed phase resource boundary");
            return Map.copyOf(results);
        }

        private CgroupSnapshot snapshot() throws IOException {
            Map<String, Long> cpu = keyValues(Files.readAllLines(cgroup.resolve("cpu.stat")), 0);
            Map<String, Long> io = keyValues(Files.readAllLines(cgroup.resolve("io.stat")), 1);
            return new CgroupSnapshot(
                System.nanoTime(),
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

        ContainerResources result(String name) throws Exception {
            String inspect = command(List.of("docker", "inspect", "--format",
                "{{.State.OOMKilled}}|{{.RestartCount}}|{{.HostConfig.NanoCpus}}|"
                    + "{{.HostConfig.Memory}}|{{.HostConfig.PidsLimit}}", name),
                Duration.ofSeconds(10)).trim();
            String[] fields = inspect.split("\\|");
            require(fields.length == 5, "unexpected Docker resource inspection");
            long nanoCpus = Long.parseLong(fields[2]);
            long memory = Long.parseLong(fields[3]);
            long pids = Long.parseLong(fields[4]);
            require(nanoCpus == CPUS * 1_000_000_000L, "Docker CPU limit mismatch");
            require(memory == MEMORY_BYTES, "Docker memory limit mismatch");
            require(pids == PIDS, "Docker PID limit mismatch");
            return new ContainerResources(maximumMemory.get(),
                Double.longBitsToDouble(maximumCpuBits.get()), maximumPids.get(), samples.get(),
                Boolean.parseBoolean(fields[0]), Integer.parseInt(fields[1]),
                nanoCpus, memory, pids);
        }
    }
}
