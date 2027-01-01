package com.example.magrathea.s3api.adapter.web;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.zip.CRC32;

/**
 * Binary encoder for the canonical AWS EventStream wire format
 * ({@code application/vnd.amazon.eventstream}) returned by S3 {@code SelectObjectContent}.
 *
 * <p>Each EventStream message frame uses big-endian framing:
 * <pre>
 *   [4-byte totalByteLength]
 *   [4-byte headersByteLength]
 *   [4-byte preludeCrc32]
 *   [headers (headersByteLength bytes)]
 *   [payload]
 *   [4-byte messageCrc32]
 * </pre>
 */
public final class AwsEventStreamEncoder {

    private static final byte HEADER_VALUE_TYPE_STRING = 7;

    private AwsEventStreamEncoder() {
    }

    public static byte[] encodeSelectStream(byte[] recordsPayload, long bytesScanned, long bytesReturned) {
        ByteArrayOutputStream stream = new ByteArrayOutputStream();
        if (recordsPayload != null && recordsPayload.length > 0) {
            stream.writeBytes(encodeRecordsFrame(recordsPayload));
        }
        stream.writeBytes(encodeStatsFrame(bytesScanned, bytesReturned));
        stream.writeBytes(encodeEndFrame());
        return stream.toByteArray();
    }

    public static byte[] encodeRecordsFrame(byte[] recordsPayload) {
        Map<String, String> recordsHeaders = new LinkedHashMap<>();
        recordsHeaders.put(":message-type", "event");
        recordsHeaders.put(":event-type", "Records");
        recordsHeaders.put(":content-type", "application/octet-stream");
        return encodeFrame(recordsHeaders, recordsPayload);
    }

    public static byte[] encodeStatsFrame(long bytesScanned, long bytesReturned) {
        String statsXml = "<Stats xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
            + "<BytesScanned>" + bytesScanned + "</BytesScanned>"
            + "<BytesProcessed>" + bytesScanned + "</BytesProcessed>"
            + "<BytesReturned>" + bytesReturned + "</BytesReturned>"
            + "</Stats>";
        Map<String, String> statsHeaders = new LinkedHashMap<>();
        statsHeaders.put(":message-type", "event");
        statsHeaders.put(":event-type", "Stats");
        statsHeaders.put(":content-type", "text/xml");
        return encodeFrame(statsHeaders, statsXml.getBytes(StandardCharsets.UTF_8));
    }

    public static byte[] encodeProgressFrame(long bytesScanned, long bytesReturned) {
        String progressXml = "<Progress xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
            + "<BytesScanned>" + bytesScanned + "</BytesScanned>"
            + "<BytesProcessed>" + bytesScanned + "</BytesProcessed>"
            + "<BytesReturned>" + bytesReturned + "</BytesReturned>"
            + "</Progress>";
        Map<String, String> progressHeaders = new LinkedHashMap<>();
        progressHeaders.put(":message-type", "event");
        progressHeaders.put(":event-type", "Progress");
        progressHeaders.put(":content-type", "text/xml");
        return encodeFrame(progressHeaders, progressXml.getBytes(StandardCharsets.UTF_8));
    }

    public static byte[] encodeErrorFrame(String errorCode, String errorMessage) {
        Map<String, String> errorHeaders = new LinkedHashMap<>();
        errorHeaders.put(":message-type", "error");
        errorHeaders.put(":error-code", errorCode != null ? errorCode : "ProcessingTimeError");
        errorHeaders.put(":error-message", errorMessage != null ? errorMessage : "S3 Select processing error");
        return encodeFrame(errorHeaders, new byte[0]);
    }

    public static byte[] encodeEndFrame() {
        Map<String, String> endHeaders = new LinkedHashMap<>();
        endHeaders.put(":message-type", "event");
        endHeaders.put(":event-type", "End");
        return encodeFrame(endHeaders, new byte[0]);
    }

    public static byte[] encodeFrame(Map<String, String> headers, byte[] payload) {
        byte[] encodedHeaders = encodeHeaders(headers);
        byte[] safePayload = payload != null ? payload : new byte[0];
        int totalLength = 12 + encodedHeaders.length + safePayload.length + 4;

        ByteBuffer frame = ByteBuffer.allocate(totalLength);
        frame.putInt(totalLength);
        frame.putInt(encodedHeaders.length);

        CRC32 preludeCrc = new CRC32();
        preludeCrc.update(frame.array(), 0, 8);
        frame.putInt((int) preludeCrc.getValue());

        frame.put(encodedHeaders);
        frame.put(safePayload);

        CRC32 messageCrc = new CRC32();
        messageCrc.update(frame.array(), 0, totalLength - 4);
        frame.putInt((int) messageCrc.getValue());
        return frame.array();
    }

    private static byte[] encodeHeaders(Map<String, String> headers) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (var entry : headers.entrySet()) {
            byte[] nameBytes = entry.getKey().getBytes(StandardCharsets.UTF_8);
            byte[] valueBytes = entry.getValue().getBytes(StandardCharsets.UTF_8);
            out.write(nameBytes.length & 0xFF);
            out.writeBytes(nameBytes);
            out.write(HEADER_VALUE_TYPE_STRING);
            out.write((valueBytes.length >>> 8) & 0xFF);
            out.write(valueBytes.length & 0xFF);
            out.writeBytes(valueBytes);
        }
        return out.toByteArray();
    }
}
