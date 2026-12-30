package com.example.magrathea.cli;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Shared local sync &amp; Files On-Demand engine used by {@code magrathea sync} CLI and the
 * <b>Magrathea Drive</b> desktop client over {@code /sync/v1/...}.
 *
 * <p>Zero third-party dependencies (pure Java 21 {@link HttpClient} + {@link Files}), compiled
 * cleanly under both JVM and GraalVM 25 {@code native-image}.</p>
 */
public final class MagratheaDriveSyncEngine {

    public static final String CURSOR_STATE_FILE = ".magrathea-drive.state";
    public static final String STUB_SUFFIX = ".magrathea-stub.json";

    private static final Pattern EVENT_OBJ_PATTERN = Pattern.compile("\\{[^{}]*\"cursor\"\\s*:\\s*\\d+[^{}]*}");
    private static final Pattern STR_FIELD = Pattern.compile("\"([^\"]+)\"\\s*:\\s*\"([^\"]*)\"");
    private static final Pattern NUM_FIELD = Pattern.compile("\"([^\"]+)\"\\s*:\\s*(-?\\d+)");

    private final HttpClient http;
    private final String baseEndpoint;
    private final String basicAuthHeader;

    public MagratheaDriveSyncEngine(String endpointUrl, String username, String password) {
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        this.baseEndpoint = stripSlash(endpointUrl);
        if (username != null && !username.isBlank() && password != null) {
            String raw = username + ":" + password;
            this.basicAuthHeader = "Basic " + Base64.getEncoder().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
        } else {
            this.basicAuthHeader = null;
        }
    }

    public record PushSummary(int uploaded, int conflicts) {}

    public record PullSummary(long previousCursor, long newCursor, int appliedFiles, int deletedFiles, int onDemandStubs) {}

    public PushSummary pushDirectory(Path localDir, String bucket) throws IOException, InterruptedException {
        Files.createDirectories(localDir);
        Properties state = loadState(localDir);
        int uploaded = 0;
        int conflicts = 0;

        List<Path> files;
        try (var stream = Files.walk(localDir)) {
            files = stream.filter(Files::isRegularFile)
                .filter(p -> !p.getFileName().toString().equals(CURSOR_STATE_FILE))
                .filter(p -> !p.getFileName().toString().endsWith(STUB_SUFFIX))
                .filter(p -> !p.getFileName().toString().contains(".conflict-"))
                .toList();
        }

        for (Path file : files) {
            String relKey = localDir.relativize(file).toString().replace('\\', '/');
            byte[] data = Files.readAllBytes(file);
            String knownEtag = state.getProperty("etag." + relKey);

            HttpRequest.Builder req = request(baseEndpoint + "/sync/v1/" + encSeg(bucket) + "/files/" + encKey(relKey))
                .header("Content-Type", "application/octet-stream")
                .PUT(HttpRequest.BodyPublishers.ofByteArray(data));
            if (knownEtag != null && !knownEtag.isBlank()) {
                req.header("If-Match", "\"" + knownEtag.replace("\"", "") + "\"");
            }

            HttpResponse<String> resp = http.send(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (resp.statusCode() == 412) {
                // Conflict detected via If-Match! Preserve local edits as a conflict copy and pull remote truth.
                Path conflictCopy = file.resolveSibling(file.getFileName() + ".conflict-local");
                Files.write(conflictCopy, data, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
                conflicts++;
                continue;
            }
            if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                throw new IOException("Sync push failed for " + relKey + ": HTTP " + resp.statusCode() + " " + resp.body());
            }
            String newEtag = resp.headers().firstValue("ETag").orElse("").replace("\"", "");
            state.setProperty("etag." + relKey, newEtag);
            uploaded++;
        }
        saveState(localDir, state);
        return new PushSummary(uploaded, conflicts);
    }

    public PullSummary pullDelta(Path localDir, String bucket, String prefix, boolean filesOnDemand)
            throws IOException, InterruptedException {
        Files.createDirectories(localDir);
        Properties state = loadState(localDir);
        long since = Long.parseLong(state.getProperty("cursor", "0"));

        String url = baseEndpoint + "/sync/v1/" + encSeg(bucket) + "/changes?since=" + since
            + (prefix != null && !prefix.isBlank() ? "&prefix=" + encSeg(prefix) : "");
        HttpResponse<String> resp = http.send(request(url).GET().build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() != 200) {
            throw new IOException("Sync changes failed: HTTP " + resp.statusCode() + " " + resp.body());
        }

        long nextCursor = extractLong(resp.body(), "nextCursor", since);
        List<Map<String, String>> events = parseEvents(resp.body());

        int applied = 0;
        int deleted = 0;
        int stubs = 0;

        for (Map<String, String> ev : events) {
            String key = ev.get("key");
            String type = ev.getOrDefault("changeType", "UPSERT");
            long size = Long.parseLong(ev.getOrDefault("sizeBytes", "0"));
            String etag = ev.getOrDefault("etag", "");
            if (key == null || key.isBlank()) continue;

            Path targetFile = localDir.resolve(key);
            Path stubFile = localDir.resolve(key + STUB_SUFFIX);
            if (targetFile.getParent() != null) {
                Files.createDirectories(targetFile.getParent());
            }

            if ("DELETE".equals(type)) {
                Files.deleteIfExists(targetFile);
                Files.deleteIfExists(stubFile);
                state.remove("etag." + key);
                deleted++;
            } else if (filesOnDemand) {
                String stubJson = "{\"bucket\":\"" + bucket + "\",\"key\":\"" + key
                    + "\",\"sizeBytes\":" + size + ",\"etag\":\"" + etag + "\",\"hydrated\":false}";
                Files.deleteIfExists(targetFile);
                Files.writeString(stubFile, stubJson, StandardCharsets.UTF_8);
                state.setProperty("etag." + key, etag);
                stubs++;
            } else {
                byte[] bytes = downloadFullOrRange(bucket, key, null);
                Files.deleteIfExists(stubFile);
                Files.write(targetFile, bytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
                state.setProperty("etag." + key, etag);
                applied++;
            }
        }

        state.setProperty("cursor", Long.toString(nextCursor));
        saveState(localDir, state);
        return new PullSummary(since, nextCursor, applied, deleted, stubs);
    }

    public byte[] hydrateOnDemand(Path localTargetFile, String bucket, String key, String byteRangeOrNull)
            throws IOException, InterruptedException {
        byte[] bytes = downloadFullOrRange(bucket, key, byteRangeOrNull);
        if (localTargetFile != null) {
            if (localTargetFile.getParent() != null) {
                Files.createDirectories(localTargetFile.getParent());
            }
            Files.write(localTargetFile, bytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            if (byteRangeOrNull == null || byteRangeOrNull.isBlank()) {
                Files.deleteIfExists(Path.of(localTargetFile.toString() + STUB_SUFFIX));
            }
        }
        return bytes;
    }

    public String zeroCopyMove(String bucket, String sourceKey, String targetKey)
            throws IOException, InterruptedException {
        String body = "{\"sourceKey\":\"" + escape(sourceKey) + "\",\"targetKey\":\"" + escape(targetKey) + "\"}";
        HttpRequest req = request(baseEndpoint + "/sync/v1/" + encSeg(bucket) + "/move")
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
            .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() != 200) {
            throw new IOException("Sync move failed: HTTP " + resp.statusCode() + " " + resp.body());
        }
        return resp.body();
    }

    public String rewindVersion(String bucket, String key, String versionId)
            throws IOException, InterruptedException {
        String url = baseEndpoint + "/sync/v1/" + encSeg(bucket) + "/rewind/" + encKey(key)
            + "?versionId=" + encSeg(versionId);
        HttpResponse<String> resp = http.send(
            request(url).POST(HttpRequest.BodyPublishers.noBody()).build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() != 200) {
            throw new IOException("Version rewind failed: HTTP " + resp.statusCode() + " " + resp.body());
        }
        return resp.body();
    }

    private byte[] downloadFullOrRange(String bucket, String key, String byteRangeOrNull)
            throws IOException, InterruptedException {
        HttpRequest.Builder req = request(baseEndpoint + "/sync/v1/" + encSeg(bucket) + "/files/" + encKey(key)).GET();
        if (byteRangeOrNull != null && !byteRangeOrNull.isBlank()) {
            String hdr = byteRangeOrNull.startsWith("bytes=") ? byteRangeOrNull : "bytes=" + byteRangeOrNull;
            req.header("Range", hdr);
        }
        HttpResponse<byte[]> resp = http.send(req.build(), HttpResponse.BodyHandlers.ofByteArray());
        if (resp.statusCode() != 200 && resp.statusCode() != 206) {
            throw new IOException("Hydrate GET failed for " + key + ": HTTP " + resp.statusCode());
        }
        return resp.body();
    }

    private HttpRequest.Builder request(String url) {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(10));
        if (basicAuthHeader != null) {
            b.header("Authorization", basicAuthHeader);
        }
        return b;
    }

    private static Properties loadState(Path dir) throws IOException {
        Properties p = new Properties();
        Path f = dir.resolve(CURSOR_STATE_FILE);
        if (Files.exists(f)) {
            try (var in = Files.newInputStream(f)) {
                p.load(in);
            }
        }
        return p;
    }

    private static void saveState(Path dir, Properties p) throws IOException {
        Path f = dir.resolve(CURSOR_STATE_FILE);
        try (var out = Files.newOutputStream(f)) {
            p.store(out, "Magrathea Drive Sync Cursor & ETag State");
        }
    }

    private static List<Map<String, String>> parseEvents(String json) {
        List<Map<String, String>> out = new ArrayList<>();
        Matcher objMatcher = EVENT_OBJ_PATTERN.matcher(json);
        while (objMatcher.find()) {
            String block = objMatcher.group();
            Map<String, String> map = new LinkedHashMap<>();
            Matcher sm = STR_FIELD.matcher(block);
            while (sm.find()) {
                map.put(sm.group(1), sm.group(2));
            }
            Matcher nm = NUM_FIELD.matcher(block);
            while (nm.find()) {
                map.putIfAbsent(nm.group(1), nm.group(2));
            }
            out.add(map);
        }
        return out;
    }

    private static long extractLong(String json, String field, long fallback) {
        Matcher m = Pattern.compile("\"" + field + "\"\\s*:\\s*(\\d+)").matcher(json);
        return m.find() ? Long.parseLong(m.group(1)) : fallback;
    }

    private static String stripSlash(String u) {
        String s = u.trim();
        while (s.endsWith("/")) {
            s = s.substring(0, s.length() - 1);
        }
        return s;
    }

    private static String encSeg(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String encKey(String key) {
        String[] parts = key.split("/", -1);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < parts.length; i++) {
            if (i > 0) sb.append('/');
            sb.append(encSeg(parts[i]));
        }
        return sb.toString();
    }

    private static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
