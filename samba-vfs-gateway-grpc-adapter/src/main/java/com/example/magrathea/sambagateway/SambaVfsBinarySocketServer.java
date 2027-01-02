package com.example.magrathea.sambagateway;

import com.example.magrathea.sambagateway.protocol.v1.*;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;

/**
 * Dedicated framed binary TCP server ({@code MVFS1}) for the native C shared library
 * {@code libmagrathea_vfs.so} / {@code vfs_magrathea.so} (ADR 0136).
 *
 * <p>Every binary socket request delegates 1-to-1 to {@link SambaVfsGatewayServiceImpl} so
 * native C VFS clients and gRPC clients share the exact same HMAC delegation verifier,
 * {@code ObjectStoreAuthorizerPort}, and {@code object-store-reactive-application} S3 engine.</p>
 */
public final class SambaVfsBinarySocketServer implements SmartLifecycle {

    private static final byte[] MAGIC = "MVFS1".getBytes(StandardCharsets.US_ASCII);

    // Must match magrathea_vfs_status_t in magrathea_vfs_bridge.h
    private static final int ST_OK = 0;
    private static final int ST_INVALID_ARG = -1;
    private static final int ST_PATH_TRAVERSAL = -2;
    private static final int ST_UNAUTHENTICATED = -3;
    private static final int ST_PERMISSION_DENIED = -4;
    private static final int ST_NOT_FOUND = -5;
    private static final int ST_LOCKED = -6;
    private static final int ST_TIMEOUT = -7;
    private static final int ST_LIMIT_EXCEEDED = -9;
    private static final int ST_IO = -10;
    private static final int ST_ALREADY_EXISTS = -11;

    private final SambaGatewayProperties properties;
    private final SambaVfsGatewayServiceImpl service;
    private volatile ServerSocket serverSocket;
    private volatile ExecutorService executor;
    private volatile boolean running;

    public SambaVfsBinarySocketServer(
            SambaGatewayProperties properties,
            SambaVfsGatewayServiceImpl service) {
        this.properties = Objects.requireNonNull(properties, "properties");
        this.service = Objects.requireNonNull(service, "service");
    }

    @Override
    public synchronized void start() {
        if (running || !properties.isBinarySocketEnabled()) {
            return;
        }
        try {
            InetAddress bindAddr = InetAddress.getByName(properties.getBindHost());
            serverSocket = new ServerSocket(properties.getBinarySocketPort(), 64, bindAddr);
            executor = Executors.newVirtualThreadPerTaskExecutor();
            running = true;
            ServerSocket active = serverSocket;
            executor.submit(() -> acceptLoop(active));
        } catch (IOException ex) {
            throw new UncheckedIOException("Failed to start Samba VFS binary socket server", ex);
        }
    }

    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        ServerSocket sock = serverSocket;
        serverSocket = null;
        if (sock != null) {
            try {
                sock.close();
            } catch (IOException ignored) {
            }
        }
        ExecutorService exec = executor;
        executor = null;
        if (exec != null) {
            exec.shutdownNow();
            try {
                exec.awaitTermination(3, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    public int boundPort() {
        ServerSocket active = serverSocket;
        if (active == null || !running) {
            throw new IllegalStateException("Samba VFS binary socket server is not running");
        }
        return active.getLocalPort();
    }

    private void acceptLoop(ServerSocket active) {
        while (running && !active.isClosed()) {
            try {
                Socket client = active.accept();
                client.setTcpNoDelay(true);
                client.setSoTimeout((int) Math.min(Integer.MAX_VALUE, properties.getOperationTimeoutMillis() * 2));
                ExecutorService exec = executor;
                if (exec != null && running) {
                    exec.submit(() -> handleConnection(client));
                } else {
                    client.close();
                }
            } catch (IOException ex) {
                if (!running || active.isClosed()) {
                    return;
                }
            }
        }
    }

    private void handleConnection(Socket socket) {
        try (Socket s = socket;
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream(), 65536));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream(), 65536))) {
            while (running && !s.isClosed()) {
                byte[] magic = new byte[5];
                try {
                    in.readFully(magic);
                } catch (EOFException eof) {
                    return;
                }
                for (int i = 0; i < 5; i++) {
                    if (magic[i] != MAGIC[i]) {
                        writeResponse(out, ST_INVALID_ARG, false, false, 0L, 0L, "", new byte[0]);
                        return;
                    }
                }
                String op = readStr(in);
                String gwId = readStr(in);
                String gwCred = readStr(in);
                String subjectId = readStr(in);
                String hmacHex = readStr(in);
                long issuedAt = in.readLong();
                long expiresAt = in.readLong();
                String nonce = readStr(in);
                String bucket = readStr(in);
                String key = readStr(in);
                String str2 = readStr(in);
                String str3 = readStr(in);
                long arg1 = in.readLong();
                long arg2 = in.readLong();
                int flags = in.readUnsignedByte();
                byte[] payload = readBytes(in, properties.getMaxInboundMessageBytes());

                GatewayDelegationEnvelope env = GatewayDelegationEnvelope.newBuilder()
                        .setGatewayPrincipalId(gwId)
                        .setGatewayCredential(gwCred)
                        .setDelegatedSubjectId(subjectId)
                        .setDelegationProofHmacHex(hmacHex)
                        .setIssuedAtEpochSec(issuedAt)
                        .setExpiresAtEpochSec(expiresAt)
                        .setNonce(nonce)
                        .build();

                dispatchBinaryOp(out, op, env, bucket, key, str2, str3, arg1, arg2, flags, payload);
            }
        } catch (IOException ignored) {
        }
    }

    private void dispatchBinaryOp(
            DataOutputStream out,
            String op,
            GatewayDelegationEnvelope env,
            String bucket,
            String key,
            String str2,
            String str3,
            long arg1,
            long arg2,
            int flags,
            byte[] payload) throws IOException {
        Duration timeout = Duration.ofMillis(properties.getOperationTimeoutMillis());
        try {
            switch (op) {
                case "Stat" -> {
                    StatResponse r = service.statReactive(StatRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setKey(key).build()).block(timeout);
                    writeResponse(out, ST_OK, r.getExists(),
                            r.getKind() == EntryKind.ENTRY_KIND_DIRECTORY,
                            r.getSizeBytes(), r.getMtimeEpochSec(), r.getEtag(), new byte[0]);
                }
                case "MakeDir" -> {
                    MakeDirResponse r = service.makeDirReactive(MakeDirRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setKey(key).build()).block(timeout);
                    writeResponse(out, ST_OK, r.getCreated(), true, 0L, 0L, "", new byte[0]);
                }
                case "ListDir" -> {
                    ListDirResponse r = service.listDirReactive(ListDirRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setPrefix(key)
                            .setContinuationToken(str2)
                            .setMaxEntries((int) arg1).build()).block(timeout);
                    StringBuilder lines = new StringBuilder();
                    for (DirEntry e : r.getEntriesList()) {
                        lines.append(e.getKind() == EntryKind.ENTRY_KIND_DIRECTORY ? "D|" : "F|")
                                .append(e.getName()).append('|')
                                .append(e.getSizeBytes()).append('|')
                                .append(e.getMtimeEpochSec()).append('|')
                                .append(e.getEtag().replace("\n", "")).append('\n');
                    }
                    writeResponse(out, ST_OK, r.getTruncated(), true,
                            r.getEntriesCount(), 0L, r.getNextContinuationToken(),
                            lines.toString().getBytes(StandardCharsets.UTF_8));
                }
                case "ReadRange" -> {
                    ReadRangeResponse r = service.readRangeReactive(ReadRangeRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setKey(key)
                            .setOffset(arg1).setLength((int) arg2).build()).block(timeout);
                    writeResponse(out, ST_OK, true, false,
                            r.getTotalSizeBytes(), 0L, r.getEtag(), r.getData().toByteArray());
                }
                case "WriteObject", "WriteExclusive" -> {
                    boolean exclusive = "WriteExclusive".equals(op) || (flags & 0x02) != 0;
                    WriteObjectResponse r = service.writeObjectReactive(WriteObjectRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setKey(key)
                            .setData(ByteString.copyFrom(payload))
                            .setLockToken(str3)
                            .setIfNoneMatchAny(exclusive)
                            .setStorageClass(str2)
                            .build()).block(timeout);
                    writeResponse(out, ST_OK, true, false, r.getBytesWritten(), 0L, r.getEtag(), new byte[0]);
                }
                case "RenameObject" -> {
                    boolean overwrite = (flags & 0x01) != 0;
                    RenameObjectResponse r = service.renameObjectReactive(RenameObjectRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setSourceKey(key)
                            .setDestinationKey(str2).setOverwrite(overwrite).setLockToken(str3)
                            .build()).block(timeout);
                    writeResponse(out, ST_OK, r.getOverwritten(), false, 0L, 0L, "", new byte[0]);
                }
                case "DeleteObject" -> {
                    DeleteObjectResponse r = service.deleteObjectReactive(DeleteObjectRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setKey(key).setLockToken(str3)
                            .build()).block(timeout);
                    writeResponse(out, r.getDeleted() ? ST_OK : ST_NOT_FOUND, r.getDeleted(),
                            false, 0L, 0L, "", new byte[0]);
                }
                case "AcquireLock" -> {
                    AcquireLockResponse r = service.acquireLockReactive(AcquireLockRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setKey(key)
                            .setTtlSeconds(arg1 > 0 ? arg1 : 120L).build()).block(timeout);
                    writeResponse(out, ST_OK, true, false, 0L, r.getExpiresAtEpochSec(), r.getLockToken(), new byte[0]);
                }
                case "ReleaseLock" -> {
                    ReleaseLockResponse r = service.releaseLockReactive(ReleaseLockRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setKey(key).setLockToken(str3)
                            .build()).block(timeout);
                    writeResponse(out, ST_OK, r.getReleased(), false, 0L, 0L, "", new byte[0]);
                }
                case "SetXattr" -> {
                    SetXattrResponse r = service.setXattrReactive(SetXattrRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setKey(key)
                            .setAttrName(str2).setAttrValue(ByteString.copyFrom(payload))
                            .setLockToken(str3).build()).block(timeout);
                    writeResponse(out, ST_OK, r.getUpdated(), false, 0L, 0L, "", new byte[0]);
                }
                case "GetXattr" -> {
                    GetXattrResponse r = service.getXattrReactive(GetXattrRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setKey(key).setAttrName(str2)
                            .build()).block(timeout);
                    writeResponse(out, r.getFound() ? ST_OK : ST_NOT_FOUND, r.getFound(),
                            false, r.getAttrValue().size(), 0L, "", r.getAttrValue().toByteArray());
                }
                case "RemoveXattr" -> {
                    RemoveXattrResponse r = service.removeXattrReactive(RemoveXattrRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setKey(key).setAttrName(str2)
                            .setLockToken(str3).build()).block(timeout);
                    writeResponse(out, ST_OK, r.getRemoved(), false, 0L, 0L, "", new byte[0]);
                }
                case "ListXattrs" -> {
                    ListXattrsResponse r = service.listXattrsReactive(ListXattrsRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setKey(key).build()).block(timeout);
                    StringBuilder names = new StringBuilder();
                    for (String n : r.getAttrNamesList()) {
                        names.append(n).append('\n');
                    }
                    writeResponse(out, ST_OK, true, false, r.getAttrNamesCount(), 0L, "",
                            names.toString().getBytes(StandardCharsets.UTF_8));
                }
                case "StatVfs" -> {
                    StatVfsResponse r = service.statVfsReactive(StatVfsRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).build()).block(timeout);
                    writeResponse(out, ST_OK, true, true, r.getTotalBytes(), r.getFreeBytes(),
                            Long.toString(r.getObjectCount()), new byte[0]);
                }
                case "MultipartInit" -> {
                    InitiateMultipartResponse r = service.initiateMultipartReactive(InitiateMultipartRequest.newBuilder()
                            .setDelegation(env).setBucket(bucket).setKey(key)
                            .setStorageClass(str2).setLockToken(str3).build()).block(timeout);
                    writeResponse(out, ST_OK, true, false, 0L, 0L, r.getUploadId(), new byte[0]);
                }
                case "MultipartUploadPart" -> {
                    Flux<DataBuffer> content = payload.length == 0
                            ? Flux.empty()
                            : Flux.just(DefaultDataBufferFactory.sharedInstance.wrap(payload));
                    UploadMultipartPartResponse r = service.uploadMultipartPartSingleReactive(
                            env, bucket, key, str2, (int) arg1, content).block(timeout);
                    writeResponse(out, ST_OK, true, false, r.getSizeBytes(), r.getPartNumber(), r.getEtag(), new byte[0]);
                }
                case "MultipartCopyPartRange" -> {
                    UploadMultipartPartResponse r = service.copyMultipartPartRangeReactive(
                            CopyMultipartPartRangeRequest.newBuilder()
                                    .setDelegation(env).setBucket(bucket).setKey(key)
                                    .setUploadId(str2)
                                    .setSourceKey(str3)
                                    .setPartNumber((int) (arg2 >>> 32))
                                    .setStartOffsetInclusive(arg1)
                                    .setEndOffsetInclusive(arg2 & 0xFFFFFFFFL)
                                    .build()).block(timeout);
                    writeResponse(out, ST_OK, true, false, r.getSizeBytes(), r.getPartNumber(), r.getEtag(), new byte[0]);
                }
                case "MultipartComplete" -> {
                    List<CompletedMultipartPart> parts = parsePartsCsv(
                            new String(payload, StandardCharsets.UTF_8));
                    CompleteMultipartResponse r = service.completeMultipartReactive(
                            CompleteMultipartRequest.newBuilder()
                                    .setDelegation(env).setBucket(bucket).setKey(key)
                                    .setUploadId(str2).setLockToken(str3)
                                    .addAllParts(parts)
                                    .build()).block(timeout);
                    writeResponse(out, ST_OK, true, false, r.getTotalSizeBytes(), 0L, r.getEtag(), new byte[0]);
                }
                case "MultipartAbort" -> {
                    AbortMultipartResponse r = service.abortMultipartReactive(
                            AbortMultipartRequest.newBuilder()
                                    .setDelegation(env).setBucket(bucket).setKey(key)
                                    .setUploadId(str2).build()).block(timeout);
                    writeResponse(out, ST_OK, r.getAborted(), false, 0L, 0L, "", new byte[0]);
                }
                default -> writeResponse(out, ST_INVALID_ARG, false, false, 0L, 0L, "", new byte[0]);
            }
        } catch (Throwable failure) {
            int code = mapStatusToNative(SambaVfsGatewayServiceImpl.mapError(failure));
            writeResponse(out, code, false, false, 0L, 0L, "", new byte[0]);
        }
    }

    private static List<CompletedMultipartPart> parsePartsCsv(String csv) {
        if (csv == null || csv.isBlank()) {
            return List.of();
        }
        List<CompletedMultipartPart> list = new ArrayList<>();
        for (String item : csv.trim().split(",")) {
            if (item.isBlank()) {
                continue;
            }
            int colon = item.indexOf(':');
            if (colon <= 0) {
                throw new IllegalArgumentException("Invalid multipart completion entry: " + item);
            }
            int partNum = Integer.parseInt(item.substring(0, colon).trim());
            String etag = item.substring(colon + 1).trim();
            list.add(CompletedMultipartPart.newBuilder()
                    .setPartNumber(partNum).setEtag(etag).build());
        }
        return list;
    }

    private static int mapStatusToNative(StatusRuntimeException sre) {
        Status.Code code = sre.getStatus().getCode();
        String desc = sre.getStatus().getDescription() == null ? "" : sre.getStatus().getDescription();
        return switch (code) {
            case INVALID_ARGUMENT -> desc.contains("traversal") ? ST_PATH_TRAVERSAL : ST_INVALID_ARG;
            case UNAUTHENTICATED -> ST_UNAUTHENTICATED;
            case PERMISSION_DENIED -> ST_PERMISSION_DENIED;
            case NOT_FOUND -> ST_NOT_FOUND;
            case ALREADY_EXISTS -> ST_ALREADY_EXISTS;
            case FAILED_PRECONDITION -> ST_LOCKED;
            case DEADLINE_EXCEEDED -> ST_TIMEOUT;
            case RESOURCE_EXHAUSTED -> ST_LIMIT_EXCEEDED;
            default -> ST_IO;
        };
    }

    private static String readStr(DataInputStream in) throws IOException {
        int len = in.readUnsignedShort();
        if (len == 0) {
            return "";
        }
        byte[] buf = new byte[len];
        in.readFully(buf);
        return new String(buf, StandardCharsets.UTF_8);
    }

    private static byte[] readBytes(DataInputStream in, int maxLen) throws IOException {
        int len = in.readInt();
        if (len < 0 || len > maxLen) {
            throw new IOException("Frame payload length out of bounds: " + len);
        }
        if (len == 0) {
            return new byte[0];
        }
        byte[] buf = new byte[len];
        in.readFully(buf);
        return buf;
    }

    private static void writeResponse(
            DataOutputStream out,
            int status,
            boolean exists,
            boolean isDir,
            long sizeBytes,
            long mtimeEpochSec,
            String strOut,
            byte[] payloadOut) throws IOException {
        out.write(MAGIC);
        out.writeInt(status);
        out.writeByte(exists ? 1 : 0);
        out.writeByte(isDir ? 1 : 0);
        out.writeLong(sizeBytes);
        out.writeLong(mtimeEpochSec);
        byte[] strBytes = (strOut == null ? "" : strOut).getBytes(StandardCharsets.UTF_8);
        out.writeShort(Math.min(strBytes.length, 65535));
        out.write(strBytes, 0, Math.min(strBytes.length, 65535));
        byte[] body = payloadOut == null ? new byte[0] : payloadOut;
        out.writeInt(body.length);
        if (body.length > 0) {
            out.write(body);
        }
        out.flush();
    }
}
