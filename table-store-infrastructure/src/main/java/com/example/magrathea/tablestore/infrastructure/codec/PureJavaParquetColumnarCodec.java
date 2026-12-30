package com.example.magrathea.tablestore.infrastructure.codec;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Zero-Hadoop, pure-Java 21 **Apache Parquet Format v1 ({@code PAR1})** columnar encoder and
 * column-projected Range decoder using standard Thrift Compact Protocol {@code PageHeader} and
 * {@code FileMetaData} structures.
 *
 * <p>Supports {@code REQUIRED} flat columns of physical types {@code INT64} (long/timestamp),
 * {@code BOOLEAN}, and {@code BYTE_ARRAY} ({@code UTF8} string), recording per-column min/max
 * {@code Statistics} and exact {@code data_page_offset} + {@code total_compressed_size} so
 * analytical query engines and Magrathea's column-projected {@code Range GET} reader can skip row
 * groups via predicate pushdown and fetch only projected column chunks!</p>
 */
public final class PureJavaParquetColumnarCodec {

    private static final byte[] PAR1_MAGIC = {'P', 'A', 'R', '1'};

    // Parquet physical types (parquet.thrift enum Type)
    public static final int TYPE_BOOLEAN = 0;
    public static final int TYPE_INT64 = 2;
    public static final int TYPE_BYTE_ARRAY = 6;

    // Thrift Compact Protocol wire types
    private static final byte CT_BOOLEAN_TRUE = 1;
    private static final byte CT_I32 = 5;
    private static final byte CT_I64 = 6;
    private static final byte CT_BINARY = 8;
    private static final byte CT_LIST = 9;
    private static final byte CT_STRUCT = 12;

    public record ColumnSpec(int fieldId, String name, int parquetType) {
        public static ColumnSpec int64(int fieldId, String name) {
            return new ColumnSpec(fieldId, name, TYPE_INT64);
        }

        public static ColumnSpec utf8(int fieldId, String name) {
            return new ColumnSpec(fieldId, name, TYPE_BYTE_ARRAY);
        }

        public static ColumnSpec bool(int fieldId, String name) {
            return new ColumnSpec(fieldId, name, TYPE_BOOLEAN);
        }
    }

    public record ColumnChunkDescriptor(
            String name,
            int parquetType,
            long numValues,
            long dataPageOffset,
            long totalByteSize,
            byte[] minValue,
            byte[] maxValue) {

        public long minInt64() {
            return ByteBuffer.wrap(minValue).order(ByteOrder.LITTLE_ENDIAN).getLong();
        }

        public long maxInt64() {
            return ByteBuffer.wrap(maxValue).order(ByteOrder.LITTLE_ENDIAN).getLong();
        }

        public String minUtf8() {
            return new String(minValue, StandardCharsets.UTF_8);
        }

        public String maxUtf8() {
            return new String(maxValue, StandardCharsets.UTF_8);
        }
    }

    public record ParquetFooterMetadata(
            long numRows,
            List<ColumnSpec> schema,
            List<ColumnChunkDescriptor> columnChunks) {

        public ColumnChunkDescriptor findColumn(String colName) {
            for (ColumnChunkDescriptor c : columnChunks) {
                if (c.name().equalsIgnoreCase(colName)) {
                    return c;
                }
            }
            return null;
        }
    }

    private PureJavaParquetColumnarCodec() {}

    /**
     * Writes rows into a genuine {@code PAR1} Apache Parquet file byte array with per-column chunks
     * and Compact Thrift {@code FileMetaData} footer.
     */
    public static byte[] writeParquetFile(
            List<ColumnSpec> columns, List<Map<String, Object>> rows) {
        int rowCount = rows.size();
        ByteArrayOutputStream fileOut = new ByteArrayOutputStream(Math.max(512, rowCount * 64));
        fileOut.writeBytes(PAR1_MAGIC);

        List<ColumnChunkDescriptor> chunkDescriptors = new ArrayList<>(columns.size());
        long totalRowGroupBytes = 0L;

        for (ColumnSpec col : columns) {
            long chunkStartOffset = fileOut.size();
            EncodedColumnValues encoded = encodePlainColumnValues(col, rows);
            byte[] pageHeader = encodeDataPageHeader(encoded.payload.length, rowCount);
            fileOut.writeBytes(pageHeader);
            fileOut.writeBytes(encoded.payload);
            long chunkSize = fileOut.size() - chunkStartOffset;
            totalRowGroupBytes += chunkSize;
            chunkDescriptors.add(new ColumnChunkDescriptor(
                col.name(),
                col.parquetType(),
                rowCount,
                chunkStartOffset,
                chunkSize,
                encoded.minBytes,
                encoded.maxBytes));
        }

        byte[] footerBytes = encodeFileMetaData(
            columns, chunkDescriptors, rowCount, totalRowGroupBytes);
        fileOut.writeBytes(footerBytes);

        byte[] footerLenLe = new byte[4];
        ByteBuffer.wrap(footerLenLe).order(ByteOrder.LITTLE_ENDIAN).putInt(footerBytes.length);
        fileOut.writeBytes(footerLenLe);
        fileOut.writeBytes(PAR1_MAGIC);
        return fileOut.toByteArray();
    }

    /**
     * Parses the trailing bytes of a Parquet file (e.g. fetched via HTTP {@code Range: bytes=-N})
     * to extract schema, row count, column chunk byte offsets, and min/max statistics without
     * reading column data pages.
     */
    public static ParquetFooterMetadata readFooterFromSuffixBytes(byte[] suffixBytes) {
        if (suffixBytes == null || suffixBytes.length < 12) {
            throw new IllegalArgumentException("Parquet suffix too short: "
                + (suffixBytes == null ? 0 : suffixBytes.length));
        }
        int len = suffixBytes.length;
        if (suffixBytes[len - 4] != 'P'
                || suffixBytes[len - 3] != 'A'
                || suffixBytes[len - 2] != 'R'
                || suffixBytes[len - 1] != '1') {
            throw new IllegalArgumentException("Invalid trailing PAR1 magic in Parquet footer");
        }
        int footerLen = ByteBuffer.wrap(suffixBytes, len - 8, 4)
            .order(ByteOrder.LITTLE_ENDIAN).getInt();
        int footerStart = len - 8 - footerLen;
        if (footerLen <= 0 || footerStart < 0) {
            throw new IllegalArgumentException(
                "Suffix buffer (" + len + " bytes) smaller than Parquet footer (" + footerLen + " + 8)");
        }
        CompactReader r = new CompactReader(suffixBytes, footerStart, footerStart + footerLen);
        List<ColumnSpec> schema = new ArrayList<>();
        List<ColumnChunkDescriptor> chunks = new ArrayList<>();
        long numRows = 0L;

        int prevFieldId = 0;
        while (true) {
            FieldHeader fh = r.readFieldHeader(prevFieldId);
            if (fh == null) break;
            prevFieldId = fh.fieldId;
            switch (fh.fieldId) {
                case 2 -> { // schema: list<SchemaElement>
                    ListHeader lh = r.readListHeader();
                    for (int i = 0; i < lh.size; i++) {
                        ColumnSpec elem = decodeSchemaElement(r, i);
                        if (i > 0 && elem != null) {
                            schema.add(elem);
                        }
                    }
                }
                case 3 -> numRows = r.readZigZagVarLong(); // num_rows
                case 4 -> { // row_groups: list<RowGroup>
                    ListHeader lh = r.readListHeader();
                    for (int rg = 0; rg < lh.size; rg++) {
                        decodeRowGroup(r, chunks);
                    }
                }
                default -> r.skipValue(fh.type);
            }
        }
        return new ParquetFooterMetadata(numRows, schema, chunks);
    }

    /**
     * Decodes a single column chunk fetched via targeted HTTP {@code Range: bytes=start-end}.
     */
    public static List<Object> decodeColumnChunkBytes(
            ColumnChunkDescriptor chunk, byte[] chunkBytes) {
        CompactReader r = new CompactReader(chunkBytes, 0, chunkBytes.length);
        int uncompressedSize = 0;
        int numValues = (int) chunk.numValues();
        int prevFieldId = 0;
        while (true) {
            FieldHeader fh = r.readFieldHeader(prevFieldId);
            if (fh == null) break;
            prevFieldId = fh.fieldId;
            switch (fh.fieldId) {
                case 2 -> uncompressedSize = r.readZigZagVarInt();
                case 5 -> { // DataPageHeader struct
                    int dpPrev = 0;
                    while (true) {
                        FieldHeader dfh = r.readFieldHeader(dpPrev);
                        if (dfh == null) break;
                        dpPrev = dfh.fieldId;
                        if (dfh.fieldId == 1) {
                            numValues = r.readZigZagVarInt();
                        } else {
                            r.skipValue(dfh.type);
                        }
                    }
                }
                default -> r.skipValue(fh.type);
            }
        }
        int valOffset = r.pos;
        if (valOffset + uncompressedSize > chunkBytes.length) {
            throw new IllegalArgumentException("Truncated Parquet column chunk for " + chunk.name());
        }
        List<Object> values = new ArrayList<>(numValues);
        if (chunk.parquetType() == TYPE_INT64) {
            ByteBuffer bb = ByteBuffer.wrap(chunkBytes, valOffset, uncompressedSize)
                .order(ByteOrder.LITTLE_ENDIAN);
            for (int i = 0; i < numValues; i++) {
                values.add(bb.getLong());
            }
        } else if (chunk.parquetType() == TYPE_BOOLEAN) {
            for (int i = 0; i < numValues; i++) {
                int byteIdx = valOffset + (i >>> 3);
                boolean bit = ((chunkBytes[byteIdx] >>> (i & 7)) & 1) == 1;
                values.add(bit);
            }
        } else {
            ByteBuffer bb = ByteBuffer.wrap(chunkBytes, valOffset, uncompressedSize)
                .order(ByteOrder.LITTLE_ENDIAN);
            for (int i = 0; i < numValues; i++) {
                int strLen = bb.getInt();
                byte[] sb = new byte[strLen];
                bb.get(sb);
                values.add(new String(sb, StandardCharsets.UTF_8));
            }
        }
        return values;
    }

    /**
     * Convenience helper: materializes projected rows from a map of decoded column vectors.
     */
    public static List<Map<String, Object>> zipProjectedColumns(
            List<String> columnOrder, Map<String, List<Object>> columnVectors, int rowCount, int limit) {
        int take = Math.min(rowCount, Math.max(0, limit));
        List<Map<String, Object>> out = new ArrayList<>(take);
        for (int i = 0; i < take; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            for (String col : columnOrder) {
                List<Object> vec = columnVectors.get(col);
                row.put(col, (vec != null && i < vec.size()) ? vec.get(i) : null);
            }
            out.add(row);
        }
        return out;
    }

    // ── Internal Plain Value + Thrift Compact Protocol Encoders ──

    private record EncodedColumnValues(byte[] payload, byte[] minBytes, byte[] maxBytes) {}

    private static EncodedColumnValues encodePlainColumnValues(
            ColumnSpec col, List<Map<String, Object>> rows) {
        if (col.parquetType() == TYPE_INT64) {
            byte[] buf = new byte[rows.size() * 8];
            ByteBuffer bb = ByteBuffer.wrap(buf).order(ByteOrder.LITTLE_ENDIAN);
            long min = Long.MAX_VALUE;
            long max = Long.MIN_VALUE;
            for (Map<String, Object> r : rows) {
                Object v = r.get(col.name());
                long lv = (v instanceof Number n) ? n.longValue()
                    : (v == null ? 0L : Long.parseLong(v.toString()));
                bb.putLong(lv);
                if (lv < min) min = lv;
                if (lv > max) max = lv;
            }
            if (rows.isEmpty()) {
                min = 0L;
                max = 0L;
            }
            byte[] minB = new byte[8];
            byte[] maxB = new byte[8];
            ByteBuffer.wrap(minB).order(ByteOrder.LITTLE_ENDIAN).putLong(min);
            ByteBuffer.wrap(maxB).order(ByteOrder.LITTLE_ENDIAN).putLong(max);
            return new EncodedColumnValues(buf, minB, maxB);
        }
        if (col.parquetType() == TYPE_BOOLEAN) {
            byte[] buf = new byte[(rows.size() + 7) >>> 3];
            boolean min = true;
            boolean max = false;
            for (int i = 0; i < rows.size(); i++) {
                Object v = rows.get(i).get(col.name());
                boolean bv = (v instanceof Boolean b) ? b : Boolean.parseBoolean(String.valueOf(v));
                if (bv) {
                    buf[i >>> 3] |= (byte) (1 << (i & 7));
                    max = true;
                } else {
                    min = false;
                }
            }
            if (rows.isEmpty()) {
                min = false;
                max = false;
            }
            return new EncodedColumnValues(
                buf, new byte[] {(byte) (min ? 1 : 0)}, new byte[] {(byte) (max ? 1 : 0)});
        }
        // TYPE_BYTE_ARRAY (UTF8)
        ByteArrayOutputStream bos = new ByteArrayOutputStream(rows.size() * 24);
        String minStr = null;
        String maxStr = null;
        byte[] lenBuf = new byte[4];
        for (Map<String, Object> r : rows) {
            Object v = r.get(col.name());
            String s = v == null ? "" : v.toString();
            if (minStr == null || s.compareTo(minStr) < 0) minStr = s;
            if (maxStr == null || s.compareTo(maxStr) > 0) maxStr = s;
            byte[] sb = s.getBytes(StandardCharsets.UTF_8);
            ByteBuffer.wrap(lenBuf).order(ByteOrder.LITTLE_ENDIAN).putInt(sb.length);
            bos.writeBytes(lenBuf);
            bos.writeBytes(sb);
        }
        byte[] minRaw = (minStr == null ? "" : minStr).getBytes(StandardCharsets.UTF_8);
        byte[] maxRaw = (maxStr == null ? "" : maxStr).getBytes(StandardCharsets.UTF_8);
        // Apache Parquet default statistics.truncate.length = 64 bytes so footers remain compact
        if (minRaw.length > 64) {
            minRaw = java.util.Arrays.copyOf(minRaw, 64);
        }
        if (maxRaw.length > 64) {
            maxRaw = java.util.Arrays.copyOf(maxRaw, 64);
            for (int i = 63; i >= 0; i--) {
                if ((maxRaw[i] & 0xFF) < 0xFF) {
                    maxRaw[i]++;
                    break;
                }
            }
        }
        return new EncodedColumnValues(bos.toByteArray(), minRaw, maxRaw);
    }

    private static byte[] encodeDataPageHeader(int byteLen, int numValues) {
        CompactWriter w = new CompactWriter();
        int prev = 0;
        prev = w.writeI32Field(prev, 1, 0);         // type = DATA_PAGE (0)
        prev = w.writeI32Field(prev, 2, byteLen);   // uncompressed_page_size
        prev = w.writeI32Field(prev, 3, byteLen);   // compressed_page_size
        w.writeFieldBegin(prev, 5, CT_STRUCT);      // data_page_header
        int dp = 0;
        dp = w.writeI32Field(dp, 1, numValues);     // num_values
        dp = w.writeI32Field(dp, 2, 0);             // encoding = PLAIN (0)
        dp = w.writeI32Field(dp, 3, 0);             // definition_level_encoding = PLAIN (0)
        w.writeI32Field(dp, 4, 0);                  // repetition_level_encoding = PLAIN (0)
        w.writeStop();
        w.writeStop();
        return w.toByteArray();
    }

    private static byte[] encodeFileMetaData(
            List<ColumnSpec> columns,
            List<ColumnChunkDescriptor> chunks,
            int rowCount,
            long totalRowGroupBytes) {
        CompactWriter w = new CompactWriter();
        int prev = 0;
        prev = w.writeI32Field(prev, 1, 1); // version = 1

        // field 2: schema (root + leaf columns)
        w.writeFieldBegin(prev, 2, CT_LIST);
        prev = 2;
        w.writeListBegin(CT_STRUCT, 1 + columns.size());
        // Root element
        int rp = 0;
        rp = w.writeStringField(rp, 4, "schema");
        w.writeI32Field(rp, 5, columns.size());
        w.writeStop();
        // Leaf elements
        for (ColumnSpec col : columns) {
            int cp = 0;
            cp = w.writeI32Field(cp, 1, col.parquetType());
            cp = w.writeI32Field(cp, 3, 0); // REQUIRED = 0
            cp = w.writeStringField(cp, 4, col.name());
            if (col.parquetType() == TYPE_BYTE_ARRAY) {
                cp = w.writeI32Field(cp, 6, 0); // ConvertedType.UTF8 = 0
            }
            w.writeI32Field(cp, 10, col.fieldId());
            w.writeStop();
        }

        // field 3: num_rows
        prev = w.writeI64Field(prev, 3, rowCount);

        // field 4: row_groups (1 RowGroup)
        w.writeFieldBegin(prev, 4, CT_LIST);
        prev = 4;
        w.writeListBegin(CT_STRUCT, 1);
        int rgPrev = 0;
        w.writeFieldBegin(rgPrev, 1, CT_LIST); // columns: list<ColumnChunk>
        rgPrev = 1;
        w.writeListBegin(CT_STRUCT, chunks.size());
        for (ColumnChunkDescriptor cc : chunks) {
            int ccPrev = 0;
            ccPrev = w.writeI64Field(ccPrev, 2, cc.dataPageOffset()); // file_offset
            w.writeFieldBegin(ccPrev, 3, CT_STRUCT); // meta_data: ColumnMetaData
            int mdPrev = 0;
            mdPrev = w.writeI32Field(mdPrev, 1, cc.parquetType());
            // encodings = [0]
            w.writeFieldBegin(mdPrev, 2, CT_LIST);
            mdPrev = 2;
            w.writeListBegin(CT_I32, 1);
            w.writeZigZagVarInt(0);
            // path_in_schema = [cc.name()]
            w.writeFieldBegin(mdPrev, 3, CT_LIST);
            mdPrev = 3;
            w.writeListBegin(CT_BINARY, 1);
            w.writeBinaryRaw(cc.name().getBytes(StandardCharsets.UTF_8));
            // codec = UNCOMPRESSED (0)
            mdPrev = w.writeI32Field(mdPrev, 4, 0);
            mdPrev = w.writeI64Field(mdPrev, 5, cc.numValues());
            mdPrev = w.writeI64Field(mdPrev, 6, cc.totalByteSize());
            mdPrev = w.writeI64Field(mdPrev, 7, cc.totalByteSize());
            mdPrev = w.writeI64Field(mdPrev, 9, cc.dataPageOffset());
            // statistics (field 12)
            w.writeFieldBegin(mdPrev, 12, CT_STRUCT);
            int stPrev = 0;
            stPrev = w.writeBinaryField(stPrev, 5, cc.maxValue()); // max_value
            w.writeBinaryField(stPrev, 6, cc.minValue());          // min_value
            w.writeStop();
            w.writeStop(); // end ColumnMetaData
            w.writeStop(); // end ColumnChunk
        }
        rgPrev = w.writeI64Field(rgPrev, 2, totalRowGroupBytes);
        w.writeI64Field(rgPrev, 3, rowCount);
        w.writeStop(); // end RowGroup

        // field 6: created_by
        w.writeStringField(prev, 6, "Magrathea TableStore Iceberg v2");
        w.writeStop(); // end FileMetaData
        return w.toByteArray();
    }

    private static ColumnSpec decodeSchemaElement(CompactReader r, int idx) {
        int type = TYPE_BYTE_ARRAY;
        String name = "";
        int fieldId = idx;
        int prev = 0;
        while (true) {
            FieldHeader fh = r.readFieldHeader(prev);
            if (fh == null) break;
            prev = fh.fieldId;
            switch (fh.fieldId) {
                case 1 -> type = r.readZigZagVarInt();
                case 4 -> name = new String(r.readBinary(), StandardCharsets.UTF_8);
                case 10 -> fieldId = r.readZigZagVarInt();
                default -> r.skipValue(fh.type);
            }
        }
        return name.isEmpty() ? null : new ColumnSpec(fieldId, name, type);
    }

    private static void decodeRowGroup(CompactReader r, List<ColumnChunkDescriptor> out) {
        int prev = 0;
        while (true) {
            FieldHeader fh = r.readFieldHeader(prev);
            if (fh == null) break;
            prev = fh.fieldId;
            if (fh.fieldId == 1) {
                ListHeader lh = r.readListHeader();
                for (int i = 0; i < lh.size; i++) {
                    out.add(decodeColumnChunk(r));
                }
            } else {
                r.skipValue(fh.type);
            }
        }
    }

    private static ColumnChunkDescriptor decodeColumnChunk(CompactReader r) {
        long fileOffset = 0L;
        int type = TYPE_BYTE_ARRAY;
        String colName = "";
        long numValues = 0L;
        long totalSize = 0L;
        long dataPageOffset = -1L;
        byte[] minVal = new byte[0];
        byte[] maxVal = new byte[0];

        int prev = 0;
        while (true) {
            FieldHeader fh = r.readFieldHeader(prev);
            if (fh == null) break;
            prev = fh.fieldId;
            if (fh.fieldId == 2) {
                fileOffset = r.readZigZagVarLong();
            } else if (fh.fieldId == 3) {
                int mdPrev = 0;
                while (true) {
                    FieldHeader mfh = r.readFieldHeader(mdPrev);
                    if (mfh == null) break;
                    mdPrev = mfh.fieldId;
                    switch (mfh.fieldId) {
                        case 1 -> type = r.readZigZagVarInt();
                        case 3 -> {
                            ListHeader lh = r.readListHeader();
                            List<String> parts = new ArrayList<>(lh.size);
                            for (int p = 0; p < lh.size; p++) {
                                parts.add(new String(r.readBinary(), StandardCharsets.UTF_8));
                            }
                            colName = String.join(".", parts);
                        }
                        case 5 -> numValues = r.readZigZagVarLong();
                        case 7 -> totalSize = r.readZigZagVarLong();
                        case 9 -> dataPageOffset = r.readZigZagVarLong();
                        case 12 -> {
                            int stPrev = 0;
                            while (true) {
                                FieldHeader sfh = r.readFieldHeader(stPrev);
                                if (sfh == null) break;
                                stPrev = sfh.fieldId;
                                if (sfh.fieldId == 5 || sfh.fieldId == 1) {
                                    maxVal = r.readBinary();
                                } else if (sfh.fieldId == 6 || sfh.fieldId == 2) {
                                    minVal = r.readBinary();
                                } else {
                                    r.skipValue(sfh.type);
                                }
                            }
                        }
                        default -> r.skipValue(mfh.type);
                    }
                }
            } else {
                r.skipValue(fh.type);
            }
        }
        return new ColumnChunkDescriptor(
            colName,
            type,
            numValues,
            dataPageOffset >= 0L ? dataPageOffset : fileOffset,
            totalSize,
            minVal,
            maxVal);
    }

    // ── Minimal Thrift Compact Protocol Primitives ──

    private record FieldHeader(int fieldId, byte type) {}
    private record ListHeader(byte elemType, int size) {}

    private static final class CompactWriter {
        private final ByteArrayOutputStream out = new ByteArrayOutputStream(256);

        void writeFieldBegin(int prevFieldId, int fieldId, byte compactType) {
            int delta = fieldId - prevFieldId;
            if (delta > 0 && delta <= 15) {
                out.write((delta << 4) | (compactType & 0x0F));
            } else {
                out.write(compactType & 0x0F);
                writeZigZagVarInt(fieldId);
            }
        }

        int writeI32Field(int prevFieldId, int fieldId, int val) {
            writeFieldBegin(prevFieldId, fieldId, CT_I32);
            writeZigZagVarInt(val);
            return fieldId;
        }

        int writeI64Field(int prevFieldId, int fieldId, long val) {
            writeFieldBegin(prevFieldId, fieldId, CT_I64);
            writeZigZagVarLong(val);
            return fieldId;
        }

        int writeStringField(int prevFieldId, int fieldId, String val) {
            return writeBinaryField(prevFieldId, fieldId, val.getBytes(StandardCharsets.UTF_8));
        }

        int writeBinaryField(int prevFieldId, int fieldId, byte[] val) {
            writeFieldBegin(prevFieldId, fieldId, CT_BINARY);
            writeBinaryRaw(val);
            return fieldId;
        }

        void writeBinaryRaw(byte[] val) {
            writeUnsignedVarInt(val.length);
            out.writeBytes(val);
        }

        void writeListBegin(byte elemType, int size) {
            if (size <= 14) {
                out.write((size << 4) | (elemType & 0x0F));
            } else {
                out.write(0xF0 | (elemType & 0x0F));
                writeUnsignedVarInt(size);
            }
        }

        void writeStop() {
            out.write(0);
        }

        void writeZigZagVarInt(int n) {
            writeUnsignedVarInt((n << 1) ^ (n >> 31));
        }

        void writeZigZagVarLong(long n) {
            writeUnsignedVarLong((n << 1) ^ (n >> 63));
        }

        void writeUnsignedVarInt(int v) {
            int val = v;
            while ((val & ~0x7F) != 0) {
                out.write((val & 0x7F) | 0x80);
                val >>>= 7;
            }
            out.write(val);
        }

        void writeUnsignedVarLong(long v) {
            long val = v;
            while ((val & ~0x7FL) != 0L) {
                out.write((int) ((val & 0x7FL) | 0x80L));
                val >>>= 7;
            }
            out.write((int) val);
        }

        byte[] toByteArray() {
            return out.toByteArray();
        }
    }

    private static final class CompactReader {
        private final byte[] buf;
        private int pos;
        private final int limit;

        CompactReader(byte[] buf, int pos, int limit) {
            this.buf = buf;
            this.pos = pos;
            this.limit = limit;
        }

        FieldHeader readFieldHeader(int prevFieldId) {
            if (pos >= limit) return null;
            int b = buf[pos++] & 0xFF;
            if (b == 0) return null;
            byte type = (byte) (b & 0x0F);
            int delta = (b >>> 4) & 0x0F;
            int fieldId = (delta == 0) ? readZigZagVarInt() : (prevFieldId + delta);
            return new FieldHeader(fieldId, type);
        }

        ListHeader readListHeader() {
            int b = buf[pos++] & 0xFF;
            byte elemType = (byte) (b & 0x0F);
            int size = (b >>> 4) & 0x0F;
            if (size == 15) {
                size = readUnsignedVarInt();
            }
            return new ListHeader(elemType, size);
        }

        int readZigZagVarInt() {
            int n = readUnsignedVarInt();
            return (n >>> 1) ^ -(n & 1);
        }

        long readZigZagVarLong() {
            long n = readUnsignedVarLong();
            return (n >>> 1) ^ -(n & 1L);
        }

        int readUnsignedVarInt() {
            int result = 0;
            int shift = 0;
            while (pos < limit) {
                int b = buf[pos++] & 0xFF;
                result |= (b & 0x7F) << shift;
                if ((b & 0x80) == 0) return result;
                shift += 7;
            }
            return result;
        }

        long readUnsignedVarLong() {
            long result = 0L;
            int shift = 0;
            while (pos < limit) {
                long b = buf[pos++] & 0xFFL;
                result |= (b & 0x7FL) << shift;
                if ((b & 0x80L) == 0L) return result;
                shift += 7;
            }
            return result;
        }

        byte[] readBinary() {
            int len = readUnsignedVarInt();
            byte[] out = new byte[len];
            System.arraycopy(buf, pos, out, 0, len);
            pos += len;
            return out;
        }

        void skipValue(byte type) {
            switch (type) {
                case CT_BOOLEAN_TRUE, 2 -> {} // inline boolean in field header (or 1 byte inside list)
                case 3 -> pos += 1; // byte
                case 4, CT_I32 -> readUnsignedVarInt();
                case CT_I64 -> readUnsignedVarLong();
                case 7 -> pos += 8; // double
                case CT_BINARY -> pos += readUnsignedVarInt();
                case CT_LIST, 10 -> {
                    ListHeader lh = readListHeader();
                    for (int i = 0; i < lh.size; i++) {
                        if (lh.elemType == CT_BOOLEAN_TRUE || lh.elemType == 2) {
                            pos += 1;
                        } else {
                            skipValue(lh.elemType);
                        }
                    }
                }
                case 11 -> { // map
                    int size = readUnsignedVarInt();
                    if (size > 0) {
                        int kv = buf[pos++] & 0xFF;
                        byte kt = (byte) ((kv >>> 4) & 0x0F);
                        byte vt = (byte) (kv & 0x0F);
                        for (int i = 0; i < size; i++) {
                            skipValue(kt);
                            skipValue(vt);
                        }
                    }
                }
                case CT_STRUCT -> {
                    int p = 0;
                    while (true) {
                        FieldHeader fh = readFieldHeader(p);
                        if (fh == null) break;
                        p = fh.fieldId;
                        skipValue(fh.type);
                    }
                }
                default -> throw new IllegalArgumentException("Unknown Thrift compact wire type: " + type);
            }
        }
    }
}
