package com.example.magrathea.bootstrap.ha3webclient;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * A real AWS CLI v2 runner for the packaged fixed-HA3 endpoint. Unlike
 * {@link SignedS3WebTestClient} (which signs raw HTTP with SigV4 and returns the native
 * S3 XML/HTTP shape), this drives the {@code aws s3api} binary over TLS and normalizes
 * the CLI's JSON output into the same {@link SignedS3WebTestClient.Response} contract
 * the shared HA3 steps already assert on: XML bodies for list/multipart subresources and
 * synthesized HTTP headers for ETag/Content-Length.
 *
 * <p>This is the second agreed validation mode for the shared S3 Business Need files
 * (AGENTS.md B.4): the same feature text, a different runner.
 */
final class AwsCliS3Client {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Duration TIMEOUT = Duration.ofSeconds(120);

    private final String endpoint;
    private final Path caCertificate;
    private final String accessKey;
    private final String secretKey;
    private final String region;

    AwsCliS3Client(String endpoint, Path caCertificate, String accessKey, String secretKey,
            String region) {
        this.endpoint = endpoint;
        this.caCertificate = caCertificate;
        this.accessKey = accessKey;
        this.secretKey = secretKey;
        this.region = region;
    }

    /** Same funnel contract as {@link SignedS3WebTestClient#request}. */
    SignedS3WebTestClient.Response request(HttpMethod method, String bucket, String key,
            Map<String, String> query, byte[] payload, MediaType contentType) {
        Map<String, String> q = query == null ? Map.of() : query;
        boolean uploads = q.containsKey("uploads");
        boolean listType = q.containsKey("list-type");
        boolean partNumber = q.containsKey("partNumber");
        boolean uploadId = q.containsKey("uploadId");

        if (method == HttpMethod.PUT && (key == null || key.isEmpty())) {
            return createBucket(bucket);
        }
        if (method == HttpMethod.PUT && partNumber && uploadId) {
            return uploadPart(bucket, key, Integer.parseInt(q.get("partNumber")),
                    q.get("uploadId"), payload);
        }
        if (method == HttpMethod.PUT) {
            return putObject(bucket, key, payload, contentType);
        }
        if (method == HttpMethod.POST && uploads) {
            return createMultipartUpload(bucket, key);
        }
        if (method == HttpMethod.POST && uploadId) {
            return completeMultipartUpload(bucket, key, q.get("uploadId"), payload);
        }
        if (method == HttpMethod.GET && uploads) {
            return listMultipartUploads(bucket);
        }
        if (method == HttpMethod.GET && listType) {
            return listObjectsV2(bucket);
        }
        if (method == HttpMethod.GET && uploadId) {
            return listParts(bucket, key, q.get("uploadId"));
        }
        if (method == HttpMethod.GET) {
            return getObject(bucket, key);
        }
        if (method == HttpMethod.HEAD) {
            return headObject(bucket, key);
        }
        if (method == HttpMethod.DELETE) {
            return deleteObject(bucket, key);
        }
        throw new UnsupportedOperationException(
                "no aws-cli mapping for " + method + " bucket=" + bucket + " key=" + key
                        + " query=" + q);
    }

    // ---- operations ----------------------------------------------------------

    private SignedS3WebTestClient.Response createBucket(String bucket) {
        CliResult result = runAws("create-bucket", "--bucket", bucket);
        return successOrError(result, "", null);
    }

    private SignedS3WebTestClient.Response putObject(String bucket, String key, byte[] body,
            MediaType contentType) {
        Path file = writeTemp(body);
        List<String> args = new ArrayList<>(List.of("put-object", "--bucket", bucket,
                "--key", key, "--content-type",
                contentType == null ? MediaType.APPLICATION_OCTET_STREAM_VALUE
                        : contentType.toString(),
                "--body", file.toString()));
        return withEtagHeader(runAws(args.toArray(new String[0])));
    }

    private SignedS3WebTestClient.Response getObject(String bucket, String key) {
        Path out = tempOutput();
        CliResult result = runAws("get-object", "--bucket", bucket, "--key", key,
                out.toString());
        if (isError(result)) {
            return errorResponse(result);
        }
        byte[] bytes = readFile(out);
        JsonNode node = parse(result.stdout());
        HttpHeaders headers = new HttpHeaders();
        headers.add("ETag", node.path("ETag").asString(null));
        headers.add("Content-Length", String.valueOf(
                node.path("ContentLength").asLong(bytes.length)));
        return new SignedS3WebTestClient.Response(200, headers, bytes);
    }

    private SignedS3WebTestClient.Response headObject(String bucket, String key) {
        CliResult result = runAws("head-object", "--bucket", bucket, "--key", key);
        if (isError(result)) {
            return errorResponse(result);
        }
        JsonNode node = parse(result.stdout());
        HttpHeaders headers = new HttpHeaders();
        headers.add("ETag", node.path("ETag").asString(null));
        headers.add("Content-Length", String.valueOf(node.path("ContentLength").asLong(-1)));
        return new SignedS3WebTestClient.Response(200, headers, new byte[0]);
    }

    private SignedS3WebTestClient.Response deleteObject(String bucket, String key) {
        CliResult result = runAws("delete-object", "--bucket", bucket, "--key", key);
        return successOrError(result, "", null);
    }

    private SignedS3WebTestClient.Response listObjectsV2(String bucket) {
        CliResult result = runAws("list-objects-v2", "--bucket", bucket);
        if (isError(result)) {
            return errorResponse(result);
        }
        StringBuilder xml = new StringBuilder("<ListBucketResult>");
        for (JsonNode object : parse(result.stdout()).path("Contents")) {
            xml.append("<Contents><Key>")
                    .append(escape(object.path("Key").asString("")))
                    .append("</Key></Contents>");
        }
        xml.append("</ListBucketResult>");
        return new SignedS3WebTestClient.Response(200, new HttpHeaders(),
                xml.toString().getBytes(StandardCharsets.UTF_8));
    }

    private SignedS3WebTestClient.Response createMultipartUpload(String bucket, String key) {
        CliResult result = runAws("create-multipart-upload", "--bucket", bucket, "--key", key);
        if (isError(result)) {
            return errorResponse(result);
        }
        String uploadId = parse(result.stdout()).path("UploadId").asString("");
        String xml = "<InitiateMultipartUploadResult><Bucket>" + escape(bucket)
                + "</Bucket><Key>" + escape(key) + "</Key><UploadId>" + escape(uploadId)
                + "</UploadId></InitiateMultipartUploadResult>";
        return new SignedS3WebTestClient.Response(200, new HttpHeaders(),
                xml.getBytes(StandardCharsets.UTF_8));
    }

    private SignedS3WebTestClient.Response uploadPart(String bucket, String key, int partNumber,
            String uploadId, byte[] body) {
        Path file = writeTemp(body);
        CliResult result = runAws("upload-part", "--bucket", bucket, "--key", key,
                "--part-number", Integer.toString(partNumber), "--upload-id", uploadId,
                "--body", file.toString());
        return withEtagHeader(result);
    }

    private SignedS3WebTestClient.Response completeMultipartUpload(String bucket, String key,
            String uploadId, byte[] completion) {
        // The shared step sends an S3 XML completion document; the CLI needs the JSON
        // MultipartUpload.Part list. Translate the <Part> elements from that document.
        List<String> jsonParts = new ArrayList<>();
        var matcher = java.util.regex.Pattern.compile(
                "<Part>.*?<PartNumber>(\\d+)</PartNumber>.*?<ETag>([^<]+)</ETag>.*?</Part>",
                java.util.regex.Pattern.DOTALL).matcher(
                        new String(completion, StandardCharsets.UTF_8));
        while (matcher.find()) {
            jsonParts.add("{\"PartNumber\":" + matcher.group(1) + ",\"ETag\":\""
                    + matcher.group(2).replace("\"", "\\\"") + "\"}");
        }
        // The --multipart-upload parameter already maps the MultipartUpload shape, so the
        // payload carries the inner {Parts:[...]} object, not a second MultipartUpload wrapper.
        String payload = "{\"Parts\":[" + String.join(",", jsonParts) + "]}";
        Path file = writeTemp(payload.getBytes(StandardCharsets.UTF_8));
        CliResult result = runAws("complete-multipart-upload", "--bucket", bucket, "--key", key,
                "--upload-id", uploadId, "--multipart-upload", "file://" + file.toString());
        return withEtagHeader(result);
    }

    private SignedS3WebTestClient.Response listParts(String bucket, String key, String uploadId) {
        CliResult result = runAws("list-parts", "--bucket", bucket, "--key", key,
                "--upload-id", uploadId);
        if (isError(result)) {
            return errorResponse(result);
        }
        StringBuilder xml = new StringBuilder("<ListPartsResult>");
        for (JsonNode part : parse(result.stdout()).path("Parts")) {
            xml.append("<Part><PartNumber>").append(part.path("PartNumber").asInt())
                    .append("</PartNumber><Size>").append(part.path("Size").asLong())
                    .append("</Size><ETag>")
                    .append(escape(part.path("ETag").asString("")))
                    .append("</ETag></Part>");
        }
        xml.append("</ListPartsResult>");
        return new SignedS3WebTestClient.Response(200, new HttpHeaders(),
                xml.toString().getBytes(StandardCharsets.UTF_8));
    }

    private SignedS3WebTestClient.Response listMultipartUploads(String bucket) {
        CliResult result = runAws("list-multipart-uploads", "--bucket", bucket);
        if (isError(result)) {
            return errorResponse(result);
        }
        StringBuilder xml = new StringBuilder("<ListMultipartUploadsResult>");
        for (JsonNode upload : parse(result.stdout()).path("Uploads")) {
            xml.append("<Upload><Key>").append(escape(upload.path("Key").asString("")))
                    .append("</Key><UploadId>")
                    .append(escape(upload.path("UploadId").asString("")))
                    .append("</UploadId></Upload>");
        }
        xml.append("</ListMultipartUploadsResult>");
        return new SignedS3WebTestClient.Response(200, new HttpHeaders(),
                xml.toString().getBytes(StandardCharsets.UTF_8));
    }

    // ---- cli plumbing --------------------------------------------------------

    private CliResult runAws(String... operationArgs) {
        List<String> command = new ArrayList<>(List.of("aws", "s3api"));
        command.addAll(List.of(operationArgs));
        command.addAll(List.of("--endpoint-url", endpoint, "--region", region,
                "--no-cli-pager", "--output", "json"));
        try {
            ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
            Map<String, String> env = builder.environment();
            env.put("AWS_ACCESS_KEY_ID", accessKey);
            env.put("AWS_SECRET_ACCESS_KEY", secretKey);
            env.put("AWS_CA_BUNDLE", caCertificate.toAbsolutePath().toString());
            env.put("AWS_DEFAULT_REGION", region);
            Process process = builder.start();
            ByteArrayOutputStream captured = new ByteArrayOutputStream();
            Thread reader = Thread.ofVirtual().name("aws-cli-output").start(() -> {
                try {
                    process.getInputStream().transferTo(captured);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            });
            boolean exited = process.waitFor(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            if (!exited) {
                process.destroyForcibly();
                reader.join(Duration.ofSeconds(5));
                throw new IllegalStateException("aws cli timed out: " + command);
            }
            reader.join();
            return new CliResult(process.exitValue(),
                    new String(captured.toByteArray(), StandardCharsets.UTF_8));
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(failure);
        }
    }

    private SignedS3WebTestClient.Response withEtagHeader(CliResult result) {
        if (isError(result)) {
            return errorResponse(result);
        }
        String etag = parse(result.stdout()).path("ETag").asString(null);
        HttpHeaders headers = new HttpHeaders();
        if (etag != null) {
            headers.add("ETag", etag);
        }
        return new SignedS3WebTestClient.Response(200, headers,
                result.stdout().getBytes(StandardCharsets.UTF_8));
    }

    private SignedS3WebTestClient.Response successOrError(CliResult result, String emptyBody,
            String unused) {
        if (isError(result)) {
            return errorResponse(result);
        }
        return new SignedS3WebTestClient.Response(200, new HttpHeaders(),
                emptyBody.getBytes(StandardCharsets.UTF_8));
    }

    private boolean isError(CliResult result) {
        return result.exitCode() != 0;
    }

    /**
     * The aws CLI signals S3 failures with a non-zero exit and a message such as
     * {@code an error occurred (NoSuchKey) when calling the GetObject operation}. Map the
     * error code to an HTTP status and synthesize the S3 XML error envelope so the shared
     * steps' 404/NoSuchKey assertions keep working.
     */
    private SignedS3WebTestClient.Response errorResponse(CliResult result) {
        String message = result.stdout();
        java.util.regex.Matcher matcher = java.util.regex.Pattern
                .compile("[Ee]rror occurred \\(([^)]+)\\)").matcher(message);
        String code = matcher.find() ? matcher.group(1) : "";
        if (code.isEmpty()) {
            if (message.contains("NoSuchKey")) {
                code = "NoSuchKey";
            } else if (message.contains("NoSuchBucket")) {
                code = "NoSuchBucket";
            } else if (message.contains("AccessDenied")) {
                code = "AccessDenied";
            }
        }
        int status = switch (code) {
            case "NoSuchKey", "NoSuchBucket", "404", "NotFound", "ResourceNotFound" -> 404;
            case "AccessDenied", "403", "Forbidden" -> 403;
            case "" -> 500;
            default -> 400;
        };
        String effectiveCode = code.isEmpty() ? "InternalError" : code;
        String xml = "<Error><Code>" + escape(effectiveCode) + "</Code></Error>";
        return new SignedS3WebTestClient.Response(status, new HttpHeaders(),
                xml.getBytes(StandardCharsets.UTF_8));
    }

    // ---- helpers -------------------------------------------------------------

    private static JsonNode parse(String json) {
        try {
            return JSON.readTree(json.isBlank() ? "{}" : json);
        } catch (RuntimeException failure) {
            return JSON.createObjectNode();
        }
    }

    private static String escape(String value) {
        return value == null ? "" : value.replace("&", "&amp;").replace("<", "&lt;")
                .replace(">", "&gt;");
    }

    private static Path writeTemp(byte[] bytes) {
        try {
            Path path = Files.createTempFile("magrathea-ha3-aws-", ".bin");
            Files.write(path, bytes == null ? new byte[0] : bytes);
            path.toFile().deleteOnExit();
            return path;
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static Path tempOutput() {
        try {
            Path path = Files.createTempFile("magrathea-ha3-aws-out-", ".bin");
            Files.deleteIfExists(path);
            path.toFile().deleteOnExit();
            return path;
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static byte[] readFile(Path path) {
        try (InputStream in = Files.newInputStream(path)) {
            return in.readAllBytes();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private record CliResult(int exitCode, String stdout) { }
}
