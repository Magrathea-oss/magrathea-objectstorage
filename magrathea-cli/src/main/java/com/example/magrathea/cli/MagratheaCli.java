package com.example.magrathea.cli;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Unified {@code magrathea} CLI (Wave 5 {@code KA-5}) providing 1-command ergonomics on par with
 * {@code mc} (MinIO), {@code garage} (GarageHQ), and {@code rc} (RustFS), plus {@code sync}
 * (<b>Magrathea Drive</b>) and {@code perf} (built-in signed S3 benchmark).
 *
 * <p>Command families:
 * {@code status}, {@code token}, {@code bucket}, {@code key}, {@code table}, {@code replicate},
 * {@code perf}, {@code sync}.</p>
 */
public final class MagratheaCli {

    private static final DateTimeFormatter AMZ_DATE =
        DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter SHORT_DATE =
        DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);

    public record CliResult(int exitCode, String stdout, String stderr) {}

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    public static void main(String[] args) {
        CliResult res = execute(args);
        if (!res.stdout().isEmpty()) {
            System.out.println(res.stdout());
        }
        if (!res.stderr().isEmpty()) {
            System.err.println(res.stderr());
        }
        if (res.exitCode() != 0) {
            System.exit(res.exitCode());
        }
    }

    public static CliResult execute(String... args) {
        return new MagratheaCli().run(args);
    }

    private static final java.util.Set<String> BOOLEAN_FLAGS = java.util.Set.of("on-demand", "help");

    private CliResult run(String[] args) {
        if (args == null || args.length == 0) {
            return new CliResult(0, usage(), "");
        }
        Map<String, String> flags = parseFlags(args);
        List<String> pos = parsePositionals(args);
        if (flags.containsKey("help") || pos.isEmpty() || "help".equals(pos.get(0))) {
            return new CliResult(0, usage(), "");
        }
        String group = pos.get(0);
        String sub = pos.size() > 1 ? pos.get(1) : "";

        try {
            return switch (group) {
                case "status" -> cmdStatus(flags);
                case "token" -> cmdToken(sub, flags);
                case "bucket" -> cmdBucket(sub, pos, flags);
                case "key" -> cmdKey(sub, pos, flags);
                case "table" -> cmdTable(sub, pos, flags);
                case "replicate" -> cmdReplicate(sub, pos, flags);
                case "perf" -> cmdPerf(flags);
                case "sync" -> cmdSync(sub, pos, flags);
                default -> new CliResult(2, "", "Unknown command: " + group + "\n" + usage());
            };
        } catch (Exception e) {
            return new CliResult(1, "", "Error: " + e.getMessage());
        }
    }

    private CliResult cmdStatus(Map<String, String> flags) throws Exception {
        String adminUrl = stripSlash(flags.getOrDefault("admin-url", "http://127.0.0.1:8081"));
        String token = flags.get("token");
        HttpResponse<String> ready = adminGet(adminUrl + "/admin/ready", token);
        HttpResponse<String> backend = adminGet(adminUrl + "/admin/backend-status", token);
        if (backend.statusCode() >= 400) {
            return new CliResult(1, "", "HTTP " + backend.statusCode() + ": " + backend.body());
        }
        return new CliResult(0, "READY=" + ready.body() + "\nBACKEND=" + backend.body(), "");
    }

    private CliResult cmdToken(String sub, Map<String, String> flags) throws Exception {
        if (!"issue".equals(sub)) {
            return new CliResult(2, "", "Usage: magrathea token issue --admin-url <url> --user <u> --password <p> [--scopes s1,s2]");
        }
        String adminUrl = stripSlash(flags.getOrDefault("admin-url", "http://127.0.0.1:8081"));
        String user = required(flags, "user");
        String pass = required(flags, "password");
        String scopesCsv = flags.getOrDefault("scopes", "admin:read,admin:write");
        int ttl = Integer.parseInt(flags.getOrDefault("ttl", "3600"));
        String[] scopes = scopesCsv.split(",");
        StringBuilder scJson = new StringBuilder("[");
        for (int i = 0; i < scopes.length; i++) {
            if (i > 0) scJson.append(',');
            scJson.append('"').append(esc(scopes[i].trim())).append('"');
        }
        scJson.append(']');
        String payload = "{\"username\":\"" + esc(user) + "\",\"password\":\"" + esc(pass)
            + "\",\"scopes\":" + scJson + ",\"ttlSeconds\":" + ttl + "}";
        HttpResponse<String> resp = adminRequest("POST", adminUrl + "/admin/security/session", payload, null);
        if (resp.statusCode() != 200) {
            return new CliResult(1, "", "Token issuance failed (" + resp.statusCode() + "): " + resp.body());
        }
        return new CliResult(0, resp.body(), "");
    }

    private CliResult cmdBucket(String sub, List<String> pos, Map<String, String> flags) throws Exception {
        String s3 = stripSlash(flags.getOrDefault("endpoint", "http://127.0.0.1:8080"));
        String admin = stripSlash(flags.getOrDefault("admin-url", "http://127.0.0.1:8081"));
        String token = flags.get("token");
        return switch (sub) {
            case "create" -> {
                String bkt = positionalAt(pos, 2, "bucket name");
                HttpResponse<String> r = s3SigV4(s3, "PUT", "/" + bkt, "", new byte[0], Map.of(), flags);
                yield checkHttp(r, "Created bucket " + bkt);
            }
            case "list" -> {
                HttpResponse<String> r = s3SigV4(s3, "GET", "/", "", new byte[0], Map.of("Accept", "application/xml"), flags);
                yield checkHttp(r, r.body());
            }
            case "quota" -> {
                String bkt = positionalAt(pos, 2, "bucket name");
                long bytes = Long.parseLong(required(flags, "bytes"));
                HttpResponse<String> r = adminRequest(
                    "PUT", admin + "/admin/buckets/" + bkt + "/quota", "{\"quotaBytes\":" + bytes + "}", token);
                yield checkHttp(r, r.body());
            }
            case "policy" -> {
                String bkt = positionalAt(pos, 2, "bucket name");
                byte[] policyBytes = Files.readAllBytes(Path.of(required(flags, "file")));
                HttpResponse<String> r = s3SigV4(s3, "PUT", "/" + bkt, "policy", policyBytes,
                    Map.of("Content-Type", "application/json"), flags);
                yield checkHttp(r, "Applied bucket policy to " + bkt);
            }
            default -> new CliResult(2, "", "Usage: magrathea bucket <create|list|quota|policy> ...");
        };
    }

    private CliResult cmdKey(String sub, List<String> pos, Map<String, String> flags) throws Exception {
        String admin = stripSlash(flags.getOrDefault("admin-url", "http://127.0.0.1:8081"));
        String token = flags.get("token");
        return switch (sub) {
            case "create" -> {
                String principal = required(flags, "principal");
                String bucket = flags.get("bucket");
                String perm = flags.getOrDefault("permission", "READ_WRITE");
                String grants = (bucket != null && !bucket.isBlank())
                    ? "[{\"bucket\":\"" + esc(bucket) + "\",\"keyPrefix\":\"\",\"permission\":\"" + esc(perm) + "\"}]"
                    : "[]";
                String json = "{\"principal\":\"" + esc(principal) + "\",\"grants\":" + grants + "}";
                HttpResponse<String> r = adminRequest("POST", admin + "/admin/security/access-keys", json, token);
                yield checkHttp(r, r.body());
            }
            case "allow" -> {
                String ak = positionalAt(pos, 2, "accessKey");
                String bucket = required(flags, "bucket");
                String perm = flags.getOrDefault("permission", "READ_WRITE");
                String json = "{\"grants\":[{\"bucket\":\"" + esc(bucket)
                    + "\",\"keyPrefix\":\"" + esc(flags.getOrDefault("prefix", ""))
                    + "\",\"permission\":\"" + esc(perm) + "\"}]}";
                HttpResponse<String> r = adminRequest("PUT", admin + "/admin/security/access-keys/" + ak + "/grants", json, token);
                yield checkHttp(r, r.body());
            }
            case "list" -> {
                HttpResponse<String> r = adminGet(admin + "/admin/security/access-keys", token);
                yield checkHttp(r, r.body());
            }
            case "revoke" -> {
                String ak = positionalAt(pos, 2, "accessKey");
                HttpResponse<String> r = adminRequest("DELETE", admin + "/admin/security/access-keys/" + ak, null, token);
                yield checkHttp(r, r.body());
            }
            default -> new CliResult(2, "", "Usage: magrathea key <create|allow|list|revoke> ...");
        };
    }

    private CliResult cmdTable(String sub, List<String> pos, Map<String, String> flags) throws Exception {
        String endpoint = stripSlash(flags.getOrDefault("endpoint", "http://127.0.0.1:8080"));
        return switch (sub) {
            case "list" -> {
                String wh = flags.get("warehouse");
                String path = (wh == null || wh.isBlank()) ? "/tables" : "/iceberg/v1/" + wh + "/namespaces";
                HttpResponse<String> r = s3SigV4(endpoint, "GET", path, "", new byte[0], Map.of(), flags);
                yield checkHttp(r, r.body());
            }
            case "inspect" -> {
                String wh = positionalAt(pos, 2, "warehouse");
                String ns = positionalAt(pos, 3, "namespace");
                String tbl = positionalAt(pos, 4, "table");
                String path = "/iceberg/v1/" + wh + "/namespaces/" + ns + "/tables/" + tbl;
                HttpResponse<String> r = s3SigV4(endpoint, "GET", path, "", new byte[0], Map.of(), flags);
                yield checkHttp(r, r.body());
            }
            default -> new CliResult(2, "", "Usage: magrathea table <list|inspect> ...");
        };
    }

    private CliResult cmdReplicate(String sub, List<String> pos, Map<String, String> flags) throws Exception {
        String s3 = stripSlash(flags.getOrDefault("endpoint", "http://127.0.0.1:8080"));
        String bkt = positionalAt(pos, 2, "sourceBucket");
        return switch (sub) {
            case "configure" -> {
                String target = required(flags, "target");
                String xml = "<ReplicationConfiguration><Role>arn:aws:iam::000000000000:role/MagratheaCliRepl</Role>"
                    + "<Rule><ID>cli-wan-rule</ID><Status>Enabled</Status><Prefix></Prefix>"
                    + "<Destination><Bucket>" + target + "</Bucket></Destination></Rule></ReplicationConfiguration>";
                HttpResponse<String> r = s3SigV4(s3, "PUT", "/" + bkt, "replication",
                    xml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml"), flags);
                yield checkHttp(r, "Configured replication on " + bkt + " -> " + target);
            }
            case "status" -> {
                HttpResponse<String> r = s3SigV4(s3, "GET", "/" + bkt, "replication", new byte[0], Map.of(), flags);
                yield checkHttp(r, r.body());
            }
            default -> new CliResult(2, "", "Usage: magrathea replicate <configure|status> <bucket> ...");
        };
    }

    private CliResult cmdPerf(Map<String, String> flags) throws Exception {
        String s3 = stripSlash(flags.getOrDefault("endpoint", "http://127.0.0.1:8080"));
        String bucket = flags.getOrDefault("bucket", "magrathea-perf-probe");
        int objSize = Integer.parseInt(flags.getOrDefault("size", "16384"));
        int ops = Integer.parseInt(flags.getOrDefault("ops", "32"));
        int concurrency = Integer.parseInt(flags.getOrDefault("concurrency", "4"));

        s3SigV4(s3, "PUT", "/" + bucket, "", new byte[0], Map.of(), flags);

        byte[] payload = new byte[objSize];
        new SecureRandom().nextBytes(payload);
        List<Long> putNanos = Collections.synchronizedList(new ArrayList<>());
        List<Long> getNanos = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger errors = new AtomicInteger();

        long startWall = System.nanoTime();
        ExecutorService pool = Executors.newFixedThreadPool(Math.max(1, concurrency));
        try {
            List<Callable<Void>> putTasks = new ArrayList<>();
            for (int i = 0; i < ops; i++) {
                final int idx = i;
                putTasks.add(() -> {
                    long t0 = System.nanoTime();
                    HttpResponse<String> r = s3SigV4(s3, "PUT", "/" + bucket + "/perf-" + idx + ".bin",
                        "", payload, Map.of(), flags);
                    putNanos.add(System.nanoTime() - t0);
                    if (r.statusCode() != 200) errors.incrementAndGet();
                    return null;
                });
            }
            for (Future<Void> f : pool.invokeAll(putTasks)) f.get();

            List<Callable<Void>> getTasks = new ArrayList<>();
            for (int i = 0; i < ops; i++) {
                final int idx = i;
                getTasks.add(() -> {
                    long t0 = System.nanoTime();
                    HttpResponse<String> r = s3SigV4(s3, "GET", "/" + bucket + "/perf-" + idx + ".bin",
                        "", new byte[0], Map.of(), flags);
                    getNanos.add(System.nanoTime() - t0);
                    if (r.statusCode() != 200) errors.incrementAndGet();
                    return null;
                });
            }
            for (Future<Void> f : pool.invokeAll(getTasks)) f.get();
        } finally {
            pool.shutdownNow();
        }
        double elapsedSec = Math.max(0.001, (System.nanoTime() - startWall) / 1_000_000_000.0);
        int totalOps = ops * 2;
        double opsPerSec = totalOps / elapsedSec;
        double mibPerSec = ((long) totalOps * objSize / (1024.0 * 1024.0)) / elapsedSec;

        Collections.sort(putNanos);
        Collections.sort(getNanos);
        double putP50Ms = percentileMs(putNanos, 0.50);
        double putP99Ms = percentileMs(putNanos, 0.99);
        double getP50Ms = percentileMs(getNanos, 0.50);
        double getP99Ms = percentileMs(getNanos, 0.99);

        String report = String.format(Locale.ROOT,
            "{\"bucket\":\"%s\",\"ops\":%d,\"sizeBytes\":%d,\"opsPerSec\":%.2f,\"mibPerSec\":%.2f,"
                + "\"putP50Ms\":%.2f,\"putP99Ms\":%.2f,\"getP50Ms\":%.2f,\"getP99Ms\":%.2f,\"errors\":%d}",
            bucket, totalOps, objSize, opsPerSec, mibPerSec, putP50Ms, putP99Ms, getP50Ms, getP99Ms, errors.get());
        return new CliResult(errors.get() == 0 ? 0 : 1, report, "");
    }

    private CliResult cmdSync(String sub, List<String> pos, Map<String, String> flags) throws Exception {
        String endpoint = stripSlash(flags.getOrDefault("endpoint", "http://127.0.0.1:8080"));
        String bucket = required(flags, "bucket");
        MagratheaDriveSyncEngine engine = new MagratheaDriveSyncEngine(
            endpoint, flags.get("user"), flags.get("password"));

        return switch (sub) {
            case "push" -> {
                Path dir = Path.of(positionalAt(pos, 2, "localDir"));
                var s = engine.pushDirectory(dir, bucket);
                yield new CliResult(0, "{\"uploaded\":" + s.uploaded() + ",\"conflicts\":" + s.conflicts() + "}", "");
            }
            case "pull" -> {
                Path dir = Path.of(positionalAt(pos, 2, "localDir"));
                boolean onDemand = "true".equalsIgnoreCase(flags.getOrDefault("on-demand", "false"));
                var s = engine.pullDelta(dir, bucket, flags.get("prefix"), onDemand);
                yield new CliResult(0,
                    "{\"previousCursor\":" + s.previousCursor() + ",\"newCursor\":" + s.newCursor()
                        + ",\"appliedFiles\":" + s.appliedFiles() + ",\"deletedFiles\":" + s.deletedFiles()
                        + ",\"onDemandStubs\":" + s.onDemandStubs() + "}",
                    "");
            }
            case "hydrate" -> {
                Path target = Path.of(positionalAt(pos, 2, "localFile"));
                String key = required(flags, "key");
                byte[] bytes = engine.hydrateOnDemand(target, bucket, key, flags.get("range"));
                yield new CliResult(0, "{\"hydratedBytes\":" + bytes.length + "}", "");
            }
            case "move" -> {
                String out = engine.zeroCopyMove(bucket, required(flags, "source"), required(flags, "target"));
                yield new CliResult(0, out, "");
            }
            case "rewind" -> {
                String out = engine.rewindVersion(bucket, required(flags, "key"), required(flags, "version-id"));
                yield new CliResult(0, out, "");
            }
            default -> new CliResult(2, "", "Usage: magrathea sync <push|pull|hydrate|move|rewind> ...");
        };
    }

    // ─────────────────────────────────────────────────────
    //  HTTP & SigV4 Helpers
    // ─────────────────────────────────────────────────────

    private HttpResponse<String> adminGet(String url, String bearerToken) throws Exception {
        return adminRequest("GET", url, null, bearerToken);
    }

    private HttpResponse<String> adminRequest(String method, String url, String jsonBody, String bearerToken)
            throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(5));
        if (bearerToken != null && !bearerToken.isBlank()) {
            b.header("Authorization", "Bearer " + bearerToken.trim());
        }
        if (jsonBody != null) {
            b.header("Content-Type", "application/json");
            b.method(method, HttpRequest.BodyPublishers.ofString(jsonBody, StandardCharsets.UTF_8));
        } else {
            b.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private HttpResponse<String> s3SigV4(
            String baseUrl,
            String method,
            String rawPath,
            String rawQuery,
            byte[] payload,
            Map<String, String> extraHeaders,
            Map<String, String> flags) throws Exception {
        String ak = flags.getOrDefault("access-key", "admin");
        String sk = flags.getOrDefault("secret-key", "change-me-local");
        String region = flags.getOrDefault("region", "us-east-1");
        String token = flags.get("session-token");

        URI uri = URI.create(baseUrl + rawPath + (rawQuery == null || rawQuery.isEmpty() ? "" : "?" + rawQuery));
        Instant now = Instant.now();
        String amzDate = AMZ_DATE.format(now);
        String shortDate = SHORT_DATE.format(now);
        String payloadSha = sha256Hex(payload);
        String canonicalQuery = canonicalizeQuery(rawQuery);

        TreeMap<String, String> signed = new TreeMap<>();
        signed.put("host", uri.getAuthority());
        signed.put("x-amz-content-sha256", payloadSha);
        signed.put("x-amz-date", amzDate);
        if (token != null && !token.isBlank()) {
            signed.put("x-amz-security-token", token);
        }

        StringBuilder ch = new StringBuilder();
        StringBuilder sh = new StringBuilder();
        for (var e : signed.entrySet()) {
            ch.append(e.getKey()).append(':').append(e.getValue().trim()).append('\n');
            if (sh.length() > 0) sh.append(';');
            sh.append(e.getKey());
        }
        String canonicalReq = method + "\n" + rawPath + "\n" + canonicalQuery + "\n"
            + ch + "\n" + sh + "\n" + payloadSha;
        String scope = shortDate + "/" + region + "/s3/aws4_request";
        String sts = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n"
            + sha256Hex(canonicalReq.getBytes(StandardCharsets.UTF_8));
        byte[] sigKey = deriveKey(sk, shortDate, region, "s3");
        String sig = HexFormat.of().formatHex(hmac(sigKey, sts));
        String auth = "AWS4-HMAC-SHA256 Credential=" + ak + "/" + scope
            + ", SignedHeaders=" + sh + ", Signature=" + sig;

        HttpRequest.Builder b = HttpRequest.newBuilder(uri)
            .timeout(Duration.ofSeconds(10))
            .header("Authorization", auth)
            .header("X-Amz-Date", amzDate)
            .header("X-Amz-Content-SHA256", payloadSha);
        if (token != null && !token.isBlank()) {
            b.header("X-Amz-Security-Token", token);
        }
        extraHeaders.forEach(b::header);
        if ("PUT".equals(method) || "POST".equals(method)) {
            b.method(method, HttpRequest.BodyPublishers.ofByteArray(payload));
        } else {
            b.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static CliResult checkHttp(HttpResponse<String> r, String okOut) {
        if (r.statusCode() >= 200 && r.statusCode() < 300) {
            return new CliResult(0, okOut, "");
        }
        return new CliResult(1, "", "HTTP " + r.statusCode() + ": " + r.body());
    }

    private static Map<String, String> parseFlags(String[] args) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            if (a.startsWith("--")) {
                String rest = a.substring(2);
                int eq = rest.indexOf('=');
                if (eq > 0) {
                    m.put(rest.substring(0, eq), rest.substring(eq + 1));
                } else if (!BOOLEAN_FLAGS.contains(rest) && i + 1 < args.length && !args[i + 1].startsWith("--")) {
                    m.put(rest, args[++i]);
                } else {
                    m.put(rest, "true");
                }
            }
        }
        return m;
    }

    private static List<String> parsePositionals(String[] args) {
        List<String> pos = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith("--")) {
                String rest = args[i].substring(2);
                if (!rest.contains("=") && !BOOLEAN_FLAGS.contains(rest)
                        && i + 1 < args.length && !args[i + 1].startsWith("--")) {
                    i++;
                }
            } else {
                pos.add(args[i]);
            }
        }
        return pos;
    }

    private static String required(Map<String, String> flags, String key) {
        String v = flags.get(key);
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException("Missing required flag --" + key);
        }
        return v;
    }

    private static String positionalAt(List<String> pos, int idx, String label) {
        if (pos.size() <= idx) {
            throw new IllegalArgumentException("Missing required argument <" + label + ">");
        }
        return pos.get(idx);
    }

    private static double percentileMs(List<Long> sortedNanos, double p) {
        if (sortedNanos.isEmpty()) return 0.0;
        int idx = Math.min(sortedNanos.size() - 1, Math.max(0, (int) Math.ceil(p * sortedNanos.size()) - 1));
        return sortedNanos.get(idx) / 1_000_000.0;
    }

    private static String canonicalizeQuery(String rawQuery) {
        if (rawQuery == null || rawQuery.isBlank()) return "";
        List<String> pairs = new ArrayList<>();
        for (String p : rawQuery.split("&")) {
            if (p.isEmpty()) continue;
            int eq = p.indexOf('=');
            String k = eq >= 0 ? p.substring(0, eq) : p;
            String v = eq >= 0 ? p.substring(eq + 1) : "";
            pairs.add(URLEncoder.encode(k, StandardCharsets.UTF_8) + "="
                + URLEncoder.encode(v, StandardCharsets.UTF_8));
        }
        pairs.sort(Comparator.naturalOrder());
        return String.join("&", pairs);
    }

    private static String stripSlash(String s) {
        String t = s.trim();
        while (t.endsWith("/")) t = t.substring(0, t.length() - 1);
        return t;
    }

    private static String esc(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static String sha256Hex(byte[] b) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
    }

    private static byte[] deriveKey(String sk, String date, String region, String service) throws Exception {
        byte[] kDate = hmac(("AWS4" + sk).getBytes(StandardCharsets.UTF_8), date);
        byte[] kRegion = hmac(kDate, region);
        byte[] kService = hmac(kRegion, service);
        return hmac(kService, "aws4_request");
    }

    private static byte[] hmac(byte[] key, String data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
    }

    private static String usage() {
        return """
            magrathea — Unified Object Storage, Lakehouse & Drive Sync CLI
            Commands:
              magrathea status    --admin-url <url> [--token <mgt_adm_...>]
              magrathea token     issue --admin-url <url> --user <u> --password <p> [--scopes admin:read,bucket:manage]
              magrathea bucket    <create|list|quota|policy> ...
              magrathea key       <create|allow|list|revoke> ...
              magrathea table     <list|inspect> ...
              magrathea replicate <configure|status> <bucket> ...
              magrathea perf      --endpoint <url> --access-key <ak> --secret-key <sk> [--size 16384] [--ops 32]
              magrathea sync      <push|pull|hydrate|move|rewind> --bucket <bkt> ...
            """;
    }
}
