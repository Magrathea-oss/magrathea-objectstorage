package com.example.magrathea.bootstrap;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/** Stores one node-bound, checksummed continuation for physical multipart-artifact cleanup. */
public final class FileMultipartArtifactCleanupCheckpointStore {

    private static final int MAGIC = 0x4d504143; // MPAC
    private static final int VERSION = 1;
    private static final int DIGEST_BYTES = 32;
    private static final int MAX_FILE_BYTES = 16 * 1024;
    private static final int MAX_CURSOR_BYTES = 4096;
    private static final ConcurrentMap<Path, Object> TASK_LOCAL_LOCKS =
            new ConcurrentHashMap<>();

    private final Path checkpointPath;
    private final UUID nodeId;
    private final Object taskLocalIoLock;

    public FileMultipartArtifactCleanupCheckpointStore(Path checkpointPath, UUID nodeId) {
        this.checkpointPath = Objects.requireNonNull(checkpointPath, "checkpointPath")
                .toAbsolutePath().normalize();
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.taskLocalIoLock = TASK_LOCAL_LOCKS.computeIfAbsent(
                this.checkpointPath, ignored -> new Object());
        if (this.checkpointPath.getParent() == null) {
            throw new IllegalArgumentException("checkpoint path must have a parent directory");
        }
    }

    /** Returns empty only when no checkpoint exists; malformed state fails closed. */
    Object taskLocalIoLock() {
        return taskLocalIoLock;
    }

    public Optional<Checkpoint> load() throws IOException {
        validateParentAndTarget();
        if (!Files.exists(checkpointPath, LinkOption.NOFOLLOW_LINKS)) {
            return Optional.empty();
        }
        if (!Files.isRegularFile(checkpointPath, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("multipart artifact cleanup checkpoint is not a regular file");
        }
        byte[] bytes;
        try (FileChannel channel = FileChannel.open(checkpointPath,
                StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
            long size = channel.size();
            if (size < DIGEST_BYTES + 4L || size > MAX_FILE_BYTES) {
                throw new IOException("multipart artifact cleanup checkpoint has invalid length");
            }
            ByteBuffer buffer = ByteBuffer.allocate(Math.toIntExact(size));
            while (buffer.hasRemaining()) {
                if (channel.read(buffer) < 0) {
                    throw new IOException("multipart artifact cleanup checkpoint changed while reading");
                }
            }
            if (channel.size() != size) {
                throw new IOException("multipart artifact cleanup checkpoint changed while reading");
            }
            bytes = buffer.array();
        }
        int payloadLength = bytes.length - DIGEST_BYTES;
        byte[] payload = Arrays.copyOf(bytes, payloadLength);
        byte[] claimedDigest = Arrays.copyOfRange(bytes, payloadLength, bytes.length);
        if (!MessageDigest.isEqual(sha256(payload), claimedDigest)) {
            throw new IOException("multipart artifact cleanup checkpoint checksum is invalid");
        }
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(payload))) {
            if (input.readInt() != MAGIC || input.readInt() != VERSION) {
                throw new IOException("multipart artifact cleanup checkpoint format is unsupported");
            }
            UUID storedNodeId = new UUID(input.readLong(), input.readLong());
            if (!nodeId.equals(storedNodeId)) {
                throw new IOException("multipart artifact cleanup checkpoint belongs to another node");
            }
            String uploadCursor = readNullableString(input);
            String partUploadId = readNullableString(input);
            Integer afterPartNumber = input.readBoolean() ? input.readInt() : null;
            if (input.available() != 0) {
                throw new IOException("multipart artifact cleanup checkpoint has trailing data");
            }
            try {
                return Optional.of(new Checkpoint(uploadCursor, partUploadId, afterPartNumber));
            } catch (IllegalArgumentException invalid) {
                throw new IOException("multipart artifact cleanup checkpoint cursor is invalid", invalid);
            }
        } catch (EOFException truncated) {
            throw new IOException("multipart artifact cleanup checkpoint is truncated", truncated);
        }
    }

    /** Atomically installs and durably flushes the supplied continuation. */
    public void save(Checkpoint checkpoint) throws IOException {
        Objects.requireNonNull(checkpoint, "checkpoint");
        validateParentAndTarget();
        byte[] payload = encode(checkpoint);
        byte[] digest = sha256(payload);
        if (payload.length + digest.length > MAX_FILE_BYTES) {
            throw new IOException("multipart artifact cleanup checkpoint exceeds the size limit");
        }
        Path temporary = checkpointPath.resolveSibling(
                checkpointPath.getFileName() + "." + UUID.randomUUID() + ".tmp");
        try {
            try (FileChannel channel = FileChannel.open(temporary,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE,
                    LinkOption.NOFOLLOW_LINKS)) {
                writeFully(channel, ByteBuffer.wrap(payload));
                writeFully(channel, ByteBuffer.wrap(digest));
                channel.force(true);
            }
            try {
                Files.move(temporary, checkpointPath,
                        StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException unsupported) {
                throw new IOException("atomic checkpoint replacement is not supported", unsupported);
            }
            forceDirectory(checkpointPath.getParent());
        } catch (IOException | RuntimeException failure) {
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    /** Removes the checkpoint and durably records the cleared continuation. */
    public void clear() throws IOException {
        validateParentAndTarget();
        if (Files.deleteIfExists(checkpointPath)) {
            forceDirectory(checkpointPath.getParent());
        }
    }

    private void validateParentAndTarget() throws IOException {
        Path root = checkpointPath.getRoot();
        Path parent = checkpointPath.getParent();
        if (root == null || parent == null) {
            throw new IOException("multipart artifact cleanup checkpoint path is invalid");
        }
        Path current = root;
        if (Files.isSymbolicLink(current)) {
            throw new IOException("multipart artifact cleanup checkpoint path contains a symbolic link");
        }
        for (Path part : root.relativize(parent)) {
            current = current.resolve(part);
            if (Files.isSymbolicLink(current)) {
                throw new IOException("multipart artifact cleanup checkpoint path contains a symbolic link");
            }
        }
        if (!Files.isDirectory(parent, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("multipart artifact cleanup checkpoint parent is not a directory");
        }
        if (Files.isSymbolicLink(checkpointPath)) {
            throw new IOException("multipart artifact cleanup checkpoint cannot be a symbolic link");
        }
        if (Files.exists(checkpointPath, LinkOption.NOFOLLOW_LINKS)
                && !Files.isRegularFile(checkpointPath, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("multipart artifact cleanup checkpoint is not a regular file");
        }
    }

    private byte[] encode(Checkpoint checkpoint) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeInt(MAGIC);
            output.writeInt(VERSION);
            output.writeLong(nodeId.getMostSignificantBits());
            output.writeLong(nodeId.getLeastSignificantBits());
            writeNullableString(output, checkpoint.uploadCursor());
            writeNullableString(output, checkpoint.partUploadId());
            output.writeBoolean(checkpoint.afterPartNumber() != null);
            if (checkpoint.afterPartNumber() != null) {
                output.writeInt(checkpoint.afterPartNumber());
            }
        }
        return bytes.toByteArray();
    }

    private static void writeNullableString(DataOutputStream output, String value)
            throws IOException {
        if (value == null) {
            output.writeInt(-1);
            return;
        }
        byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
        if (encoded.length > MAX_CURSOR_BYTES) {
            throw new IOException("multipart artifact cleanup cursor exceeds the size limit");
        }
        output.writeInt(encoded.length);
        output.write(encoded);
    }

    private static String readNullableString(DataInputStream input) throws IOException {
        int length = input.readInt();
        if (length == -1) return null;
        if (length < 0 || length > MAX_CURSOR_BYTES) {
            throw new IOException("multipart artifact cleanup cursor length is invalid");
        }
        byte[] encoded = input.readNBytes(length);
        if (encoded.length != length) {
            throw new EOFException("multipart artifact cleanup cursor is truncated");
        }
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(encoded)).toString();
        } catch (CharacterCodingException malformed) {
            throw new IOException("multipart artifact cleanup cursor is not valid UTF-8", malformed);
        }
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) channel.write(buffer);
    }

    private static void forceDirectory(Path directory) throws IOException {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private static byte[] sha256(byte[] value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    /** A zero part cursor represents retry before the first part has completed. */
    public record Checkpoint(String uploadCursor, String partUploadId, Integer afterPartNumber) {
        public Checkpoint {
            requireCursor(uploadCursor, "uploadCursor");
            requireCursor(partUploadId, "partUploadId");
            if ((partUploadId == null) != (afterPartNumber == null)) {
                throw new IllegalArgumentException(
                        "part upload ID and completed part number must be present together");
            }
            if (afterPartNumber != null && afterPartNumber < 0) {
                throw new IllegalArgumentException("part cursor cannot be negative");
            }
            if (uploadCursor == null && partUploadId == null) {
                throw new IllegalArgumentException("a cleanup continuation cursor is required");
            }
        }

        private static void requireCursor(String value, String name) {
            if (value != null && (value.isBlank()
                    || value.getBytes(StandardCharsets.UTF_8).length > MAX_CURSOR_BYTES)) {
                throw new IllegalArgumentException(name + " is blank or exceeds the size limit");
            }
        }
    }
}
