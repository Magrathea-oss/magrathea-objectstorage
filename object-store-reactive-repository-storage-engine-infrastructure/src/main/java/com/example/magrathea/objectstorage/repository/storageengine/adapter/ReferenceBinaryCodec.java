package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Compact binary codec for {@link S3ObjectManifestReferenceStore.Reference} records stored inside
 * {@code OrderedDiskReferenceIndex}.
 *
 * <p>Fixed-offset header layout allows {@link #readCommittedSize(byte[])} to read the 64-bit
 * committed object size directly at byte offset {@code 1..9} in {@code O(1)} without allocating
 * any String, UUID, or metadata map.</p>
 */
final class ReferenceBinaryCodec {

    private static final byte FORMAT_V1 = 1;
    private static final byte FLAG_INLINE = 0x01;

    private ReferenceBinaryCodec() {
    }

    static byte[] encodeKey(String bucket, String key) {
        return (bucket + "\u0000" + key).getBytes(StandardCharsets.UTF_8);
    }

    static byte[] encodeKeyString(String coordinate) {
        return coordinate.getBytes(StandardCharsets.UTF_8);
    }

    static String decodeKeyString(byte[] coordinateBytes) {
        return new String(coordinateBytes, StandardCharsets.UTF_8);
    }

    static long readCommittedSize(byte[] encodedValue) {
        if (encodedValue == null || encodedValue.length < 9) {
            return 0L;
        }
        return ByteBuffer.wrap(encodedValue, 1, 8).getLong();
    }

    static byte[] encode(S3ObjectManifestReferenceStore.Reference ref) {
        try {
            ByteArrayOutputStream raw = new ByteArrayOutputStream(256);
            DataOutputStream out = new DataOutputStream(raw);
            out.writeByte(FORMAT_V1);
            out.writeLong(ref.size()); // offset 1..9
            Instant created = ref.createdAt().toInstant();
            out.writeLong(created.getEpochSecond());
            out.writeInt(created.getNano());
            UUID mid = ref.manifestId().value();
            out.writeLong(mid.getMostSignificantBits());
            out.writeLong(mid.getLeastSignificantBits());
            out.writeByte(ref.inline() ? FLAG_INLINE : 0);

            writeString(out, ref.bucket());
            writeString(out, ref.key());
            writeNullableString(out, ref.storageClass());
            writeNullableString(out, ref.etag());
            writeString(out, ref.versionId().value());
            writeNullableString(out, ref.inlineSha256());

            Map<String, String> meta = ref.userMetadata() == null ? Map.of() : ref.userMetadata();
            out.writeInt(meta.size());
            for (Map.Entry<String, String> e : meta.entrySet()) {
                writeString(out, e.getKey());
                writeString(out, e.getValue());
            }

            Map<String, String> tags = ref.objectTags() == null ? Map.of() : ref.objectTags();
            out.writeInt(tags.size());
            for (Map.Entry<String, String> e : tags.entrySet()) {
                writeString(out, e.getKey());
                writeString(out, e.getValue());
            }
            out.flush();
            return raw.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to binary-encode Reference", e);
        }
    }

    static S3ObjectManifestReferenceStore.Reference decode(byte[] bytes) {
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
            byte version = in.readByte();
            if (version != FORMAT_V1) {
                throw new IllegalArgumentException("Unsupported Reference binary version: " + version);
            }
            long size = in.readLong();
            long epochSec = in.readLong();
            int nano = in.readInt();
            UUID manifestUuid = new UUID(in.readLong(), in.readLong());
            boolean inline = (in.readByte() & FLAG_INLINE) != 0;

            String bucket = readString(in);
            String key = readString(in);
            String storageClass = readNullableString(in);
            String etag = readNullableString(in);
            String versionId = readString(in);
            String inlineSha256 = readNullableString(in);

            int metaCount = in.readInt();
            Map<String, String> meta;
            if (metaCount == 0) {
                meta = Map.of();
            } else {
                LinkedHashMap<String, String> m = new LinkedHashMap<>(metaCount);
                for (int i = 0; i < metaCount; i++) {
                    m.put(readString(in), readString(in));
                }
                meta = Map.copyOf(m);
            }

            int tagCount = in.readInt();
            Map<String, String> tags;
            if (tagCount == 0) {
                tags = Map.of();
            } else {
                LinkedHashMap<String, String> t = new LinkedHashMap<>(tagCount);
                for (int i = 0; i < tagCount; i++) {
                    t.put(readString(in), readString(in));
                }
                tags = Map.copyOf(t);
            }

            return new S3ObjectManifestReferenceStore.Reference(
                bucket,
                key,
                storageClass,
                etag,
                meta,
                tags,
                size,
                ManifestId.of(manifestUuid),
                VersionId.of(versionId),
                ZonedDateTime.ofInstant(Instant.ofEpochSecond(epochSec, nano), ZoneOffset.UTC),
                inline,
                inlineSha256);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to binary-decode Reference", e);
        }
    }

    private static void writeNullableString(DataOutputStream out, String s) throws IOException {
        if (s == null) {
            out.writeInt(-1);
        } else {
            writeString(out, s);
        }
    }

    private static void writeString(DataOutputStream out, String s) throws IOException {
        byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(utf8.length);
        out.write(utf8);
    }

    private static String readNullableString(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len < 0) {
            return null;
        }
        byte[] utf8 = new byte[len];
        in.readFully(utf8);
        return new String(utf8, StandardCharsets.UTF_8);
    }

    private static String readString(DataInputStream in) throws IOException {
        int len = in.readInt();
        byte[] utf8 = new byte[len];
        in.readFully(utf8);
        return new String(utf8, StandardCharsets.UTF_8);
    }
}
