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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.zip.DataFormatException;
import java.util.zip.GZIPInputStream;
import java.util.zip.Inflater;

/**
 * Bounded-memory streaming SQL evaluator for S3 {@code SelectObjectContent} over
 * {@link Flux}{@code <DataBuffer>} with full expression, predicate, aggregation, JSON DOCUMENT,
 * alias/schema validation, and {@code Progress} EventStream frame support.
 */
public final class S3SelectStreamingEvaluator {

    static final int RECORDS_FRAME_FLUSH_THRESHOLD = 64 * 1024;
    static final int MAX_SINGLE_RECORD_BYTES = 1024 * 1024;
    private static final int MAX_JSON_DOCUMENT_BYTES = 32 * 1024 * 1024;

    private static final Pattern LIMIT_PATTERN = Pattern.compile("(?i)\\bLIMIT\\s+(\\d+)\\b");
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

        List<S3SelectSqlEngine.AggExpr> aggSpecs = new ArrayList<>();
        S3SelectSqlEngine.ParsedQuery parsedQuery = S3SelectSqlEngine.parse(expression, aggSpecs);

        int limit = Integer.MAX_VALUE;
        var limitMatcher = LIMIT_PATTERN.matcher(expression);
        if (limitMatcher.find()) {
            limit = Integer.parseInt(limitMatcher.group(1));
        }

        boolean jsonInput = cmd.inputSerialization() != null && cmd.inputSerialization().json() != null;
        boolean jsonDocumentInput = jsonInput
            && cmd.inputSerialization().json().type() != null
            && "DOCUMENT".equalsIgnoreCase(cmd.inputSerialization().json().type().trim());
        boolean jsonOutput = (cmd.outputSerialization() != null && cmd.outputSerialization().json() != null)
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

        String outFieldDelimiter = ",";
        String outRecordDelimiter = "\n";
        if (!jsonOutput && cmd.outputSerialization() != null && cmd.outputSerialization().csv() != null) {
            var outCsv = cmd.outputSerialization().csv();
            if (outCsv.fieldDelimiter() != null && !outCsv.fieldDelimiter().isEmpty()) {
                outFieldDelimiter = outCsv.fieldDelimiter();
            }
            if (outCsv.recordDelimiter() != null && !outCsv.recordDelimiter().isEmpty()) {
                outRecordDelimiter = outCsv.recordDelimiter();
            }
        } else if (!jsonOutput) {
            outFieldDelimiter = inFieldDelimiter;
        }

        String compression = cmd.inputSerialization() != null && cmd.inputSerialization().compressionType() != null
            ? cmd.inputSerialization().compressionType().trim().toUpperCase(Locale.ROOT)
            : "NONE";
        if (!"NONE".equals(compression) && !"GZIP".equals(compression)) {
            throw new IllegalArgumentException("Unsupported InputSerialization CompressionType: " + compression);
        }

        boolean emitProgress = cmd.requestProgress() != null && cmd.requestProgress().enabled();

        return new CompiledSelectPlan(
            parsedQuery,
            List.copyOf(aggSpecs),
            limit,
            jsonInput,
            jsonDocumentInput,
            jsonOutput,
            headerMode,
            inFieldDelimiter,
            inRecordDelimiter,
            outFieldDelimiter,
            outRecordDelimiter,
            "GZIP".equals(compression),
            emitProgress);
    }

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
                .takeUntil(ignored -> state.limitReached() || state.failed())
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

    private enum HeaderMode { NONE, IGNORE, USE }

    public record CompiledSelectPlan(
        S3SelectSqlEngine.ParsedQuery query,
        List<S3SelectSqlEngine.AggExpr> aggSpecs,
        int limit,
        boolean jsonInput,
        boolean jsonDocumentInput,
        boolean jsonOutput,
        HeaderMode headerMode,
        String inFieldDelimiter,
        byte inRecordDelimiter,
        String outFieldDelimiter,
        String outRecordDelimiter,
        boolean gzipCompressed,
        boolean emitProgress
    ) {}

    private static final class StreamingState {
        private final CompiledSelectPlan plan;
        private final DataBufferFactory bufferFactory;
        private final ByteArrayOutputStream currentLine = new ByteArrayOutputStream(256);
        private final ByteArrayOutputStream pendingRecords = new ByteArrayOutputStream(4096);
        private final ByteArrayOutputStream jsonDocBuffer;
        private final IncrementalGunzip gunzip;
        private final S3SelectSqlEngine.AggAccumulator aggAccumulator;
        private List<String> csvHeaders;
        private Map<String, Integer> csvHeaderIndex;
        private boolean firstLineSeen;
        private int emittedRows;
        private long bytesScanned;
        private long bytesReturned;
        private String processingError;

        StreamingState(CompiledSelectPlan plan, DataBufferFactory bufferFactory) {
            this.plan = plan;
            this.bufferFactory = bufferFactory;
            this.gunzip = plan.gzipCompressed() ? new IncrementalGunzip() : null;
            this.aggAccumulator = plan.query().hasAggregates()
                ? new S3SelectSqlEngine.AggAccumulator(plan.aggSpecs())
                : null;
            this.jsonDocBuffer = plan.jsonDocumentInput() ? new ByteArrayOutputStream(4096) : null;
        }

        boolean limitReached() {
            return !plan.query().hasAggregates() && emittedRows >= plan.limit();
        }

        boolean failed() {
            return processingError != null;
        }

        List<DataBuffer> onChunk(byte[] rawChunk) {
            if (limitReached() || failed() || rawChunk.length == 0) {
                return List.of();
            }
            bytesScanned += rawChunk.length;
            byte[] decoded = gunzip != null ? gunzip.feed(rawChunk) : rawChunk;
            if (plan.jsonDocumentInput()) {
                if (jsonDocBuffer.size() + decoded.length > MAX_JSON_DOCUMENT_BYTES) {
                    processingError = "JSON DOCUMENT exceeds maximum supported size";
                    return List.of();
                }
                jsonDocBuffer.writeBytes(decoded);
                return List.of();
            }
            List<DataBuffer> frames = new ArrayList<>(2);
            consumeDecodedBytes(decoded, frames);
            return frames;
        }

        List<DataBuffer> onComplete() {
            List<DataBuffer> frames = new ArrayList<>(4);
            if (!failed() && !limitReached()) {
                if (gunzip != null) {
                    byte[] tail = gunzip.finish();
                    if (tail.length > 0) {
                        if (plan.jsonDocumentInput()) {
                            jsonDocBuffer.writeBytes(tail);
                        } else {
                            consumeDecodedBytes(tail, frames);
                        }
                    }
                }
                if (plan.jsonDocumentInput()) {
                    evaluateJsonDocument();
                } else if (currentLine.size() > 0 && !limitReached() && !failed()) {
                    processLineBytes(currentLine.toByteArray());
                    currentLine.reset();
                }
            } else {
                currentLine.reset();
            }
            if (failed()) {
                frames.add(bufferFactory.wrap(
                    AwsEventStreamEncoder.encodeErrorFrame("ProcessingTimeError", processingError)));
                return frames;
            }
            if (plan.query().hasAggregates() && plan.limit() > 0) {
                emitAggregatedRow();
            }
            if (pendingRecords.size() > 0) {
                frames.add(bufferFactory.wrap(
                    AwsEventStreamEncoder.encodeRecordsFrame(pendingRecords.toByteArray())));
                pendingRecords.reset();
            }
            if (plan.emitProgress()) {
                frames.add(bufferFactory.wrap(
                    AwsEventStreamEncoder.encodeProgressFrame(bytesScanned, bytesReturned)));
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
            for (int i = 0; i < decoded.length && !limitReached() && !failed(); i++) {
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
                        csvHeaderIndex = new LinkedHashMap<>();
                        for (int i = 0; i < cols.length; i++) {
                            csvHeaderIndex.put(cols[i].toLowerCase(Locale.ROOT), i);
                        }
                        validateSchemaAgainstQuery();
                    }
                    return;
                }
            }
            if (failed()) {
                return;
            }
            if (plan.jsonInput()) {
                evaluateJsonLine(line);
            } else {
                evaluateCsvLine(line);
            }
        }

        private void validateSchemaAgainstQuery() {
            if (csvHeaderIndex == null) return;
            for (String aliasLower : plan.query().aliasMap().keySet()) {
                if (csvHeaderIndex.containsKey(aliasLower)) {
                    processingError = "multiple definition of column {" + aliasLower + "} as schema-column and alias";
                    return;
                }
            }
            for (String col : plan.query().referencedNamedColumns()) {
                String lower = col.toLowerCase(Locale.ROOT);
                if (!plan.query().aliasMap().containsKey(lower) && !csvHeaderIndex.containsKey(lower)) {
                    processingError = "alias {" + col + "} or column not exist in schema";
                    return;
                }
            }
        }

        private void evaluateJsonDocument() {
            String raw = jsonDocBuffer.toString(StandardCharsets.UTF_8).trim();
            if (raw.isEmpty()) return;
            JsonNode root;
            try {
                root = JSON_MAPPER.readTree(raw);
            } catch (Exception ex) {
                processingError = "Invalid JSON document: " + ex.getMessage();
                return;
            }
            String pathField = plan.query().jsonPathField();
            if (pathField != null && !pathField.isBlank()) {
                JsonNode target = root.get(pathField);
                if (target != null && target.isArray()) {
                    for (JsonNode elem : target) {
                        if (limitReached() || failed()) break;
                        evaluateJsonRecord(elem);
                    }
                } else if (target != null) {
                    evaluateJsonRecord(target);
                }
            } else if (root.isArray()) {
                for (JsonNode elem : root) {
                    if (limitReached() || failed()) break;
                    evaluateJsonRecord(elem);
                }
            } else {
                evaluateJsonRecord(root);
            }
        }

        private void evaluateCsvLine(String line) {
            String[] fields = line.split(Pattern.quote(plan.inFieldDelimiter()), -1);
            S3SelectSqlEngine.RowAccessor row = new S3SelectSqlEngine.RowAccessor() {
                @Override
                public S3SelectSqlEngine.Val getPositional(int zeroBased) {
                    if (zeroBased < 0 || zeroBased >= fields.length) return S3SelectSqlEngine.Val.NULL_VAL;
                    String s = fields[zeroBased];
                    return s.isEmpty() ? S3SelectSqlEngine.Val.NULL_VAL : S3SelectSqlEngine.Val.ofString(s);
                }

                @Override
                public S3SelectSqlEngine.Val getNamed(String name) {
                    if (csvHeaderIndex == null) return S3SelectSqlEngine.Val.NULL_VAL;
                    Integer idx = csvHeaderIndex.get(name.toLowerCase(Locale.ROOT));
                    return idx == null ? S3SelectSqlEngine.Val.NULL_VAL : getPositional(idx);
                }

                @Override
                public S3SelectSqlEngine.Val getPath(String root, String prop) {
                    return getNamed(prop);
                }
            };
            if (!matchesWhere(row)) {
                return;
            }
            if (plan.query().hasAggregates()) {
                aggAccumulator.accumulate(row, plan.query().aliasMap());
                return;
            }
            String rendered;
            if (plan.jsonOutput()) {
                ObjectNode obj = JSON_MAPPER.createObjectNode();
                if (plan.query().selectStar()) {
                    for (int i = 0; i < fields.length; i++) {
                        String name = (csvHeaders != null && i < csvHeaders.size()) ? csvHeaders.get(i) : "_" + (i + 1);
                        obj.put(name, fields[i]);
                    }
                } else {
                    int idx = 1;
                    for (var item : plan.query().projections()) {
                        var v = S3SelectSqlEngine.eval(item.expr(), row, plan.query().aliasMap(), null);
                        String key = item.alias() != null ? item.alias() : deriveProjectionName(item.expr(), idx);
                        putValToJson(obj, key, v);
                        idx++;
                    }
                }
                rendered = JSON_MAPPER.writeValueAsString(obj) + "\n";
            } else if (plan.query().selectStar()) {
                rendered = (plan.inFieldDelimiter().equals(plan.outFieldDelimiter())
                    ? line
                    : String.join(plan.outFieldDelimiter(), fields)) + plan.outRecordDelimiter();
            } else {
                StringBuilder sb = new StringBuilder();
                var projs = plan.query().projections();
                for (int i = 0; i < projs.size(); i++) {
                    if (i > 0) sb.append(plan.outFieldDelimiter());
                    var v = S3SelectSqlEngine.eval(projs.get(i).expr(), row, plan.query().aliasMap(), null);
                    sb.append(v.asOutputString());
                }
                sb.append(plan.outRecordDelimiter());
                rendered = sb.toString();
            }
            appendMatchedRow(rendered);
        }

        private void evaluateJsonLine(String line) {
            String trimmed = line.trim();
            if (trimmed.isEmpty()) return;
            JsonNode node;
            try {
                node = JSON_MAPPER.readTree(trimmed);
            } catch (Exception malformed) {
                throw new IllegalArgumentException("Invalid JSON input record in S3 Select: " + malformed.getMessage());
            }
            evaluateJsonRecord(node);
        }

        private void evaluateJsonRecord(JsonNode node) {
            S3SelectSqlEngine.RowAccessor row = new S3SelectSqlEngine.RowAccessor() {
                @Override
                public S3SelectSqlEngine.Val getPositional(int zeroBased) {
                    if (node != null && node.isArray() && zeroBased >= 0 && zeroBased < node.size()) {
                        return jsonNodeToVal(node.get(zeroBased));
                    }
                    return S3SelectSqlEngine.Val.NULL_VAL;
                }

                @Override
                public S3SelectSqlEngine.Val getNamed(String name) {
                    return node != null && node.isObject() ? jsonNodeToVal(node.get(name)) : S3SelectSqlEngine.Val.NULL_VAL;
                }

                @Override
                public S3SelectSqlEngine.Val getPath(String root, String prop) {
                    return getNamed(prop);
                }
            };
            if (!matchesWhere(row)) {
                return;
            }
            if (plan.query().hasAggregates()) {
                aggAccumulator.accumulate(row, plan.query().aliasMap());
                return;
            }
            String rendered;
            if (plan.query().selectStar()) {
                rendered = plan.jsonOutput()
                    ? JSON_MAPPER.writeValueAsString(node) + "\n"
                    : node.asString("") + plan.outRecordDelimiter();
            } else if (plan.jsonOutput() && !plan.jsonDocumentInput()) {
                ObjectNode projected = JSON_MAPPER.createObjectNode();
                int idx = 1;
                for (var item : plan.query().projections()) {
                    var v = S3SelectSqlEngine.eval(item.expr(), row, plan.query().aliasMap(), null);
                    String key = item.alias() != null ? item.alias() : deriveProjectionName(item.expr(), idx);
                    putValToJson(projected, key, v);
                    idx++;
                }
                rendered = JSON_MAPPER.writeValueAsString(projected) + "\n";
            } else {
                StringBuilder sb = new StringBuilder();
                var projs = plan.query().projections();
                for (int i = 0; i < projs.size(); i++) {
                    if (i > 0) sb.append(plan.outFieldDelimiter());
                    var v = S3SelectSqlEngine.eval(projs.get(i).expr(), row, plan.query().aliasMap(), null);
                    sb.append(v.asOutputString());
                }
                sb.append(plan.outRecordDelimiter());
                rendered = sb.toString();
            }
            appendMatchedRow(rendered);
        }

        private void emitAggregatedRow() {
            S3SelectSqlEngine.RowAccessor emptyRow = new S3SelectSqlEngine.RowAccessor() {
                @Override public S3SelectSqlEngine.Val getPositional(int zeroBased) { return S3SelectSqlEngine.Val.NULL_VAL; }
                @Override public S3SelectSqlEngine.Val getNamed(String name) { return S3SelectSqlEngine.Val.NULL_VAL; }
                @Override public S3SelectSqlEngine.Val getPath(String root, String prop) { return S3SelectSqlEngine.Val.NULL_VAL; }
            };
            StringBuilder sb = new StringBuilder();
            var projs = plan.query().projections();
            for (int i = 0; i < projs.size(); i++) {
                if (i > 0) sb.append(plan.outFieldDelimiter());
                var v = S3SelectSqlEngine.eval(projs.get(i).expr(), emptyRow, plan.query().aliasMap(), aggAccumulator);
                sb.append(v.asOutputString());
            }
            sb.append(plan.outRecordDelimiter());
            appendMatchedRow(sb.toString());
        }

        private boolean matchesWhere(S3SelectSqlEngine.RowAccessor row) {
            if (plan.query().whereExpr() == null) return true;
            var res = S3SelectSqlEngine.eval(plan.query().whereExpr(), row, plan.query().aliasMap(), null);
            return !res.isNull() && res.boolVal();
        }

        private static S3SelectSqlEngine.Val jsonNodeToVal(JsonNode n) {
            if (n == null || n.isNull()) return S3SelectSqlEngine.Val.NULL_VAL;
            if (n.isIntegralNumber()) return S3SelectSqlEngine.Val.ofInt(n.asLong());
            if (n.isFloatingPointNumber()) return S3SelectSqlEngine.Val.ofDouble(n.asDouble());
            if (n.isBoolean()) return S3SelectSqlEngine.Val.ofBool(n.asBoolean());
            return S3SelectSqlEngine.Val.ofString(n.asString(""));
        }

        private static String deriveProjectionName(S3SelectSqlEngine.Expr expr, int idx) {
            if (expr instanceof S3SelectSqlEngine.ColExpr col) {
                if (col.pathProp() != null) return col.pathProp();
                return col.rawName();
            }
            return "_" + idx;
        }

        private static void putValToJson(ObjectNode obj, String key, S3SelectSqlEngine.Val v) {
            if (v.isNull()) {
                obj.putNull(key);
            } else if (v.kind() == S3SelectSqlEngine.Val.Kind.NUMBER) {
                if (v.isInt()) obj.put(key, v.intVal());
                else obj.put(key, v.numVal());
            } else if (v.kind() == S3SelectSqlEngine.Val.Kind.BOOLEAN) {
                obj.put(key, v.boolVal());
            } else {
                obj.put(key, v.strVal());
            }
        }

        private void appendMatchedRow(String rendered) {
            byte[] utf8 = rendered.getBytes(StandardCharsets.UTF_8);
            pendingRecords.writeBytes(utf8);
            bytesReturned += utf8.length;
            emittedRows++;
        }
    }

    private static final class IncrementalGunzip {
        private final ByteArrayOutputStream headerBuffer = new ByteArrayOutputStream(32);
        private final Inflater inflater = new Inflater(true);
        private final byte[] scratch = new byte[16 * 1024];
        private boolean headerParsed;
        private boolean finished;

        byte[] feed(byte[] chunk) {
            if (finished || chunk.length == 0) return new byte[0];
            int offset = 0;
            if (!headerParsed) {
                headerBuffer.writeBytes(chunk);
                byte[] candidate = headerBuffer.toByteArray();
                int headerLen = parseGzipHeaderLength(candidate);
                if (headerLen < 0) return new byte[0];
                headerParsed = true;
                headerBuffer.reset();
                chunk = candidate;
                offset = headerLen;
            }
            if (offset >= chunk.length) return new byte[0];
            inflater.setInput(chunk, offset, chunk.length - offset);
            ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(chunk.length * 2, 65_536));
            try {
                while (!inflater.finished() && !inflater.needsInput()) {
                    int n = inflater.inflate(scratch);
                    if (n == 0) break;
                    out.write(scratch, 0, n);
                }
                if (inflater.finished()) finished = true;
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
            if (b.length < 10) return -1;
            if ((b[0] & 0xFF) != 0x1F || (b[1] & 0xFF) != 0x8B || (b[2] & 0xFF) != 8) {
                throw new IllegalArgumentException("Invalid GZIP magic header in S3 Select input");
            }
            int flg = b[3] & 0xFF;
            int idx = 10;
            if ((flg & 0x04) != 0) {
                if (b.length < idx + 2) return -1;
                int xlen = (b[idx] & 0xFF) | ((b[idx + 1] & 0xFF) << 8);
                idx += 2 + xlen;
                if (b.length < idx) return -1;
            }
            if ((flg & 0x08) != 0) {
                while (idx < b.length && b[idx] != 0) idx++;
                if (idx >= b.length) return -1;
                idx++;
            }
            if ((flg & 0x10) != 0) {
                while (idx < b.length && b[idx] != 0) idx++;
                if (idx >= b.length) return -1;
                idx++;
            }
            if ((flg & 0x02) != 0) {
                if (b.length < idx + 2) return -1;
                idx += 2;
            }
            return idx;
        }
    }
}
