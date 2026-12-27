package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.s3api.dto.command.SelectObjectContentCommand;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;
import java.util.zip.DataFormatException;
import java.util.zip.GZIPInputStream;
import java.util.zip.Inflater;

/**
 * Bounded-memory streaming SQL evaluator for S3 {@code SelectObjectContent} over
 * {@link Flux}{@code <DataBuffer>} without {@code DataBufferUtils.join} whole-object heap buffering.
 *
 * <p>Processes CSV and JSON Lines incrementally across arbitrary {@link DataBuffer} chunk boundaries,
 * enforces a strict 1-MiB maximum per-record line cap, flushes canonical AWS EventStream
 * {@code Records} frames in bounded 64-KiB chunks, short-circuits upstream disk reads as soon as
 * a {@code LIMIT N} clause is satisfied, and terminates with {@code Stats} and {@code End} frames.</p>
 */
public final class S3SelectStreamingEvaluator {

    static final int RECORDS_FRAME_FLUSH_THRESHOLD = 64 * 1024;
    static final int MAX_SINGLE_RECORD_BYTES = 1024 * 1024;

    private static final Pattern SELECT_FROM_PATTERN =
        Pattern.compile("(?i)^SELECT\\s+(.+?)\\s+FROM\\s+S3Object(?:\\s+[a-zA-Z_][a-zA-Z0-9_]*)?(?:\\s+.*)?$");
    private static final Pattern LIMIT_PATTERN =
        Pattern.compile("(?i)\\bLIMIT\\s+(\\d+)\\b");
    private static final Pattern WHERE_PATTERN =
        Pattern.compile("(?i)\\bWHERE\\s+(?:[a-zA-Z_][a-zA-Z0-9_]*\\.)?(_?\\w+)\\s*=\\s*'([^']*)'");
    private static final Pattern FIELD_TOKEN_PATTERN =
        Pattern.compile("(?i)^(?:[a-zA-Z_][a-zA-Z0-9_]*\\.)?(_?\\w+)$");

    private static final JsonMapper JSON_MAPPER = JsonMapper.builder().build();
    private static final DataBufferFactory DEFAULT_FACTORY = new DefaultDataBufferFactory();

    private S3SelectStreamingEvaluator() {
    }

    /**
     * Validates the SQL expression and input serialization eagerly before response headers commit.
     *
     * @throws IllegalArgumentException if the expression or serialization is invalid
     */
    public static CompiledSelectPlan compile(SelectObjectContentCommand cmd) {
        String expression = cmd.expression() == null || cmd.expression().isBlank()
            ? "SELECT * FROM S3Object"
            : cmd.expression().trim();
        if (cmd.expressionType() != null && !cmd.expressionType().isBlank()
                && !"SQL".equalsIgnoreCase(cmd.expressionType().trim())) {
            throw new IllegalArgumentException(
                "Unsupported ExpressionType: " + cmd.expressionType() + " (expected SQL)");
        }
        var selectMatcher = SELECT_FROM_PATTERN.matcher(expression);
        if (!selectMatcher.matches()) {
            throw new IllegalArgumentException(
                "Invalid S3 Select SQL expression: expected 'SELECT <projection> FROM S3Object ...'");
        }

        String projectionRaw = selectMatcher.group(1).trim();
        List<FieldRef> projections = null;
        if (!"*".equals(projectionRaw)) {
            projections = new ArrayList<>();
            for (String token : projectionRaw.split(",")) {
                projections.add(parseFieldRef(token.trim()));
            }
            if (projections.isEmpty()) {
                projections = null;
            }
        }

        FieldRef whereField = null;
        String whereExpected = null;
        var whereMatcher = WHERE_PATTERN.matcher(expression);
        if (whereMatcher.find()) {
            whereField = parseFieldRef(whereMatcher.group(1));
            whereExpected = whereMatcher.group(2);
        }

        int limit = Integer.MAX_VALUE;
        var limitMatcher = LIMIT_PATTERN.matcher(expression);
        if (limitMatcher.find()) {
            limit = Integer.parseInt(limitMatcher.group(1));
        }

        boolean jsonInput = cmd.inputSerialization() != null && cmd.inputSerialization().json() != null;
        boolean jsonOutput = cmd.outputSerialization() != null && cmd.outputSerialization().json() != null
            || (jsonInput && (cmd.outputSerialization() == null || cmd.outputSerialization().csv() == null));

        String inFieldDelimiter = ",";
        byte inRecordDelimiter = '\n';
        HeaderMode headerMode = HeaderMode.NONE;
        if (!jsonInput && cmd.inputSerialization() != null && cmd.inputSerialization().csv() != null) {
            var csv = cmd.inputSerialization().csv();
            if (csv.fieldDelimiter() != null && !csv.fieldDelimiter().isEmpty()) {
                inFieldDelimiter = csv.fieldDelimiter();
            }
            if (csv.recordDelimiter() != null && !csv.recordDelimiter().isEmpty()) {
                inRecordDelimiter = (byte) csv.recordDelimiter().charAt(0);
            }
            if ("USE".equalsIgnoreCase(csv.fileHeaderInfo())) {
                headerMode = HeaderMode.USE;
            } else if ("IGNORE".equalsIgnoreCase(csv.fileHeaderInfo())) {
                headerMode = HeaderMode.IGNORE;
            }
        }

        String outFieldDelimiter = inFieldDelimiter;
        String outRecordDelimiter = "\n";
        if (!jsonOutput && cmd.outputSerialization() != null && cmd.outputSerialization().csv() != null) {
            var outCsv = cmd.outputSerialization().csv();
            if (outCsv.fieldDelimiter() != null && !outCsv.fieldDelimiter().isEmpty()) {
                outFieldDelimiter = outCsv.fieldDelimiter();
            }
            if (outCsv.recordDelimiter() != null && !outCsv.recordDelimiter().isEmpty()) {
                outRecordDelimiter = outCsv.recordDelimiter();
            }
        }

        String compression = cmd.inputSerialization() != null && cmd.inputSerialization().compressionType() != null
            ? cmd.inputSerialization().compressionType().trim().toUpperCase(Locale.ROOT)
            : "NONE";
        if (!"NONE".equals(compression) && !"GZIP".equals(compression)) {
            throw new IllegalArgumentException("Unsupported InputSerialization CompressionType: " + compression);
        }

        return new CompiledSelectPlan(
            projections,
            whereField,
            whereExpected,
            limit,
            jsonInput,
            jsonOutput,
            headerMode,
            inFieldDelimiter,
            inRecordDelimiter,
            outFieldDelimiter,
            outRecordDelimiter,
            "GZIP".equals(compression));
    }

    /**
     * Evaluates a compiled S3 Select plan over a bounded {@link Flux}{@code <DataBuffer>} stream,
     * emitting CRC32-framed AWS EventStream binary buffers without buffering the full object.
     */
    public static Flux<DataBuffer> evaluateStream(Flux<DataBuffer> content, CompiledSelectPlan plan) {
        return evaluateStream(content, plan, DEFAULT_FACTORY);
    }

    public static Flux<DataBuffer> evaluateStream(
            Flux<DataBuffer> content,
            CompiledSelectPlan plan,
            DataBufferFactory bufferFactory) {
        return Flux.defer(() -> {
            StreamingState state = new StreamingState(plan, bufferFactory);
            return S3StreamingBody.bounded(content)
                .takeUntil(ignored -> state.limitReached())
                .concatMapIterable(buffer -> {
                    byte[] chunk = new byte[buffer.readableByteCount()];
                    try {
                        buffer.read(chunk);
                    } finally {
                        DataBufferUtils.release(buffer);
                    }
                    return state.onChunk(chunk);
                })
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release)
                .concatWith(Flux.defer(() -> Flux.fromIterable(state.onComplete())))
                .doFinally(ignored -> state.close());
        });
    }

    private static FieldRef parseFieldRef(String rawToken) {
        var matcher = FIELD_TOKEN_PATTERN.matcher(rawToken);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid field selector in S3 Select expression: " + rawToken);
        }
        String token = matcher.group(1);
        if (token.startsWith("_") && token.length() > 1) {
            try {
                int oneBased = Integer.parseInt(token.substring(1));
                if (oneBased >= 1) {
                    return new FieldRef(oneBased - 1, token);
                }
            } catch (NumberFormatException ignored) {
                // Treat as named column starting with underscore.
            }
        }
        return new FieldRef(-1, token);
    }

    private enum HeaderMode { NONE, IGNORE, USE }

    private record FieldRef(int positionalZeroBased, String fieldName) {
        int resolveCsvColumn(List<String> headerNames) {
            if (positionalZeroBased >= 0) {
                return positionalZeroBased;
            }
            if (headerNames != null) {
                for (int i = 0; i < headerNames.size(); i++) {
                    if (fieldName.equalsIgnoreCase(headerNames.get(i))) {
                        return i;
                    }
                }
            }
            return -1;
        }
    }

    public record CompiledSelectPlan(
        List<FieldRef> projections,
        FieldRef whereField,
        String whereExpected,
        int limit,
        boolean jsonInput,
        boolean jsonOutput,
        HeaderMode headerMode,
        String inFieldDelimiter,
        byte inRecordDelimiter,
        String outFieldDelimiter,
        String outRecordDelimiter,
        boolean gzipCompressed
    ) {}

    private static final class StreamingState {
        private final CompiledSelectPlan plan;
        private final DataBufferFactory bufferFactory;
        private final ByteArrayOutputStream currentLine = new ByteArrayOutputStream(256);
        private final ByteArrayOutputStream pendingRecords = new ByteArrayOutputStream(4096);
        private final IncrementalGunzip gunzip;
        private List<String> csvHeaders;
        private boolean firstLineSeen;
        private int emittedRows;
        private long bytesScanned;
        private long bytesReturned;

        StreamingState(CompiledSelectPlan plan, DataBufferFactory bufferFactory) {
            this.plan = plan;
            this.bufferFactory = bufferFactory;
            this.gunzip = plan.gzipCompressed() ? new IncrementalGunzip() : null;
        }

        boolean limitReached() {
            return emittedRows >= plan.limit();
        }

        List<DataBuffer> onChunk(byte[] rawChunk) {
            if (limitReached() || rawChunk.length == 0) {
                return List.of();
            }
            bytesScanned += rawChunk.length;
            byte[] decoded = gunzip != null ? gunzip.feed(rawChunk) : rawChunk;
            List<DataBuffer> frames = new ArrayList<>(2);
            consumeDecodedBytes(decoded, frames);
            return frames;
        }

        List<DataBuffer> onComplete() {
            List<DataBuffer> frames = new ArrayList<>(3);
            if (!limitReached()) {
                if (gunzip != null) {
                    byte[] tail = gunzip.finish();
                    if (tail.length > 0) {
                        consumeDecodedBytes(tail, frames);
                    }
                }
                if (currentLine.size() > 0 && !limitReached()) {
                    processLineBytes(currentLine.toByteArray());
                    currentLine.reset();
                }
            } else {
                currentLine.reset();
            }
            if (pendingRecords.size() > 0) {
                frames.add(bufferFactory.wrap(
                    AwsEventStreamEncoder.encodeRecordsFrame(pendingRecords.toByteArray())));
                pendingRecords.reset();
            }
            frames.add(bufferFactory.wrap(
                AwsEventStreamEncoder.encodeStatsFrame(bytesScanned, bytesReturned)));
            frames.add(bufferFactory.wrap(
                AwsEventStreamEncoder.encodeEndFrame()));
            return frames;
        }

        void close() {
            if (gunzip != null) {
                gunzip.close();
            }
        }

        private void consumeDecodedBytes(byte[] decoded, List<DataBuffer> frames) {
            byte delim = plan.inRecordDelimiter();
            for (int i = 0; i < decoded.length && !limitReached(); i++) {
                byte b = decoded[i];
                if (b == delim) {
                    processLineBytes(currentLine.toByteArray());
                    currentLine.reset();
                    flushRecordsFrameIfReady(frames);
                } else {
                    if (currentLine.size() >= MAX_SINGLE_RECORD_BYTES) {
                        throw new IllegalArgumentException(
                            "S3 Select single record exceeds 1 MiB bounded streaming line limit");
                    }
                    currentLine.write(b);
                }
            }
            flushRecordsFrameIfReady(frames);
        }

        private void flushRecordsFrameIfReady(List<DataBuffer> frames) {
            while (pendingRecords.size() >= RECORDS_FRAME_FLUSH_THRESHOLD) {
                byte[] all = pendingRecords.toByteArray();
                pendingRecords.reset();
                byte[] slice = java.util.Arrays.copyOfRange(all, 0, RECORDS_FRAME_FLUSH_THRESHOLD);
                frames.add(bufferFactory.wrap(AwsEventStreamEncoder.encodeRecordsFrame(slice)));
                if (all.length > RECORDS_FRAME_FLUSH_THRESHOLD) {
                    pendingRecords.write(
                        all, RECORDS_FRAME_FLUSH_THRESHOLD, all.length - RECORDS_FRAME_FLUSH_THRESHOLD);
                }
            }
        }

        private void processLineBytes(byte[] lineBytes) {
            int len = lineBytes.length;
            if (len > 0 && plan.inRecordDelimiter() == '\n' && lineBytes[len - 1] == '\r') {
                len--;
            }
            if (len == 0) {
                return;
            }
            String line = new String(lineBytes, 0, len, StandardCharsets.UTF_8);
            if (!firstLineSeen) {
                firstLineSeen = true;
                if (!plan.jsonInput() && plan.headerMode() != HeaderMode.NONE) {
                    if (plan.headerMode() == HeaderMode.USE) {
                        String[] cols = line.split(Pattern.quote(plan.inFieldDelimiter()), -1);
                        csvHeaders = List.of(cols);
                    }
                    return;
                }
            }
            if (plan.jsonInput()) {
                evaluateJsonLine(line);
            } else {
                evaluateCsvLine(line);
            }
        }

        private void evaluateCsvLine(String line) {
            String[] fields = line.split(Pattern.quote(plan.inFieldDelimiter()), -1);
            if (plan.whereField() != null) {
                int whereIdx = plan.whereField().resolveCsvColumn(csvHeaders);
                String actual = (whereIdx >= 0 && whereIdx < fields.length) ? fields[whereIdx] : "";
                if (!actual.equals(plan.whereExpected())) {
                    return;
                }
            }
            String rendered;
            if (plan.jsonOutput()) {
                ObjectNode obj = JSON_MAPPER.createObjectNode();
                if (plan.projections() == null) {
                    for (int i = 0; i < fields.length; i++) {
                        String name = (csvHeaders != null && i < csvHeaders.size())
                            ? csvHeaders.get(i)
                            : "_" + (i + 1);
                        obj.put(name, fields[i]);
                    }
                } else {
                    for (FieldRef ref : plan.projections()) {
                        int col = ref.resolveCsvColumn(csvHeaders);
                        String key = ref.positionalZeroBased() >= 0 && csvHeaders != null && col < csvHeaders.size()
                            ? csvHeaders.get(col)
                            : ref.fieldName();
                        obj.put(key, (col >= 0 && col < fields.length) ? fields[col] : "");
                    }
                }
                rendered = JSON_MAPPER.writeValueAsString(obj) + "\n";
            } else if (plan.projections() == null) {
                rendered = (plan.inFieldDelimiter().equals(plan.outFieldDelimiter())
                    ? line
                    : String.join(plan.outFieldDelimiter(), fields)) + plan.outRecordDelimiter();
            } else {
                StringBuilder row = new StringBuilder();
                for (int i = 0; i < plan.projections().size(); i++) {
                    if (i > 0) {
                        row.append(plan.outFieldDelimiter());
                    }
                    int col = plan.projections().get(i).resolveCsvColumn(csvHeaders);
                    if (col >= 0 && col < fields.length) {
                        row.append(fields[col]);
                    }
                }
                row.append(plan.outRecordDelimiter());
                rendered = row.toString();
            }
            appendMatchedRow(rendered);
        }

        private void evaluateJsonLine(String line) {
            String trimmed = line.trim();
            if (trimmed.isEmpty()) {
                return;
            }
            JsonNode node;
            try {
                node = JSON_MAPPER.readTree(trimmed);
            } catch (Exception malformed) {
                throw new IllegalArgumentException("Invalid JSON input record in S3 Select: " + malformed.getMessage());
            }
            if (plan.whereField() != null) {
                JsonNode candidate = resolveJsonField(node, plan.whereField());
                String actual = candidate == null || candidate.isNull() ? "" : candidate.asString("");
                if (!actual.equals(plan.whereExpected())) {
                    return;
                }
            }
            String rendered;
            if (plan.jsonOutput()) {
                if (plan.projections() == null) {
                    rendered = JSON_MAPPER.writeValueAsString(node) + "\n";
                } else {
                    ObjectNode projected = JSON_MAPPER.createObjectNode();
                    for (FieldRef ref : plan.projections()) {
                        JsonNode val = resolveJsonField(node, ref);
                        if (val != null) {
                            projected.set(ref.fieldName(), val);
                        }
                    }
                    rendered = JSON_MAPPER.writeValueAsString(projected) + "\n";
                }
            } else {
                if (plan.projections() == null) {
                    rendered = node.asString("") + plan.outRecordDelimiter();
                } else {
                    StringBuilder row = new StringBuilder();
                    for (int i = 0; i < plan.projections().size(); i++) {
                        if (i > 0) {
                            row.append(plan.outFieldDelimiter());
                        }
                        JsonNode val = resolveJsonField(node, plan.projections().get(i));
                        if (val != null && !val.isNull()) {
                            row.append(val.asString(""));
                        }
                    }
                    row.append(plan.outRecordDelimiter());
                    rendered = row.toString();
                }
            }
            appendMatchedRow(rendered);
        }

        private static JsonNode resolveJsonField(JsonNode node, FieldRef ref) {
            if (node == null) {
                return null;
            }
            if (node.isObject()) {
                return node.get(ref.fieldName());
            }
            if (node.isArray() && ref.positionalZeroBased() >= 0 && ref.positionalZeroBased() < node.size()) {
                return node.get(ref.positionalZeroBased());
            }
            return null;
        }

        private void appendMatchedRow(String rendered) {
            byte[] utf8 = rendered.getBytes(StandardCharsets.UTF_8);
            pendingRecords.writeBytes(utf8);
            bytesReturned += utf8.length;
            emittedRows++;
        }
    }

    /**
     * Incremental RFC-1952 GZIP decompressor supporting arbitrary incoming chunk boundaries
     * without materializing the entire compressed stream.
     */
    private static final class IncrementalGunzip {
        private final ByteArrayOutputStream headerBuffer = new ByteArrayOutputStream(32);
        private final Inflater inflater = new Inflater(true);
        private final byte[] scratch = new byte[16 * 1024];
        private boolean headerParsed;
        private boolean finished;

        byte[] feed(byte[] chunk) {
            if (finished || chunk.length == 0) {
                return new byte[0];
            }
            int offset = 0;
            if (!headerParsed) {
                headerBuffer.writeBytes(chunk);
                byte[] candidate = headerBuffer.toByteArray();
                int headerLen = parseGzipHeaderLength(candidate);
                if (headerLen < 0) {
                    return new byte[0];
                }
                headerParsed = true;
                headerBuffer.reset();
                chunk = candidate;
                offset = headerLen;
            }
            if (offset >= chunk.length) {
                return new byte[0];
            }
            inflater.setInput(chunk, offset, chunk.length - offset);
            ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(chunk.length * 2, 65_536));
            try {
                while (!inflater.finished() && !inflater.needsInput()) {
                    int n = inflater.inflate(scratch);
                    if (n == 0) {
                        break;
                    }
                    out.write(scratch, 0, n);
                }
                if (inflater.finished()) {
                    finished = true;
                }
            } catch (DataFormatException badGzip) {
                throw new IllegalArgumentException("Corrupt GZIP stream in S3 Select input", badGzip);
            }
            return out.toByteArray();
        }

        byte[] finish() {
            if (!headerParsed && headerBuffer.size() > 0) {
                try (GZIPInputStream gis = new GZIPInputStream(new ByteArrayInputStream(headerBuffer.toByteArray()))) {
                    return gis.readAllBytes();
                } catch (IOException badGzip) {
                    throw new IllegalArgumentException("Truncated GZIP header in S3 Select input", badGzip);
                }
            }
            return new byte[0];
        }

        void close() {
            inflater.end();
        }

        private static int parseGzipHeaderLength(byte[] b) {
            if (b.length < 10) {
                return -1;
            }
            if ((b[0] & 0xFF) != 0x1F || (b[1] & 0xFF) != 0x8B || (b[2] & 0xFF) != 8) {
                throw new IllegalArgumentException("Invalid GZIP magic header in S3 Select input");
            }
            int flg = b[3] & 0xFF;
            int idx = 10;
            if ((flg & 0x04) != 0) { // FEXTRA
                if (b.length < idx + 2) return -1;
                int xlen = (b[idx] & 0xFF) | ((b[idx + 1] & 0xFF) << 8);
                idx += 2 + xlen;
                if (b.length < idx) return -1;
            }
            if ((flg & 0x08) != 0) { // FNAME
                while (idx < b.length && b[idx] != 0) idx++;
                if (idx >= b.length) return -1;
                idx++;
            }
            if ((flg & 0x10) != 0) { // FCOMMENT
                while (idx < b.length && b[idx] != 0) idx++;
                if (idx >= b.length) return -1;
                idx++;
            }
            if ((flg & 0x02) != 0) { // FHCRC
                if (b.length < idx + 2) return -1;
                idx += 2;
            }
            return idx;
        }
    }
}
