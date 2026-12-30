package com.example.magrathea.timemachine;

import com.example.magrathea.objectstore.reactive.repository.application.ObjectWritePreconditionFailedException;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import works.magrathea.security.identity.AuthenticatedIdentity;
import works.magrathea.security.identity.CallerType;
import works.magrathea.security.identity.IdentityProvenance;
import works.magrathea.security.identity.PrincipalId;
import works.magrathea.security.ports.LocalCredentialStorePort;

/**
 * Pure-Java reactive SMB2/SMB3 + Apple {@code AAPL} Time Machine wire protocol dispatcher.
 *
 * <p>Implements {@code [MS-SMB2]} (dialects 2.0.2, 2.1, 3.0, 3.0.2), compounded PDU chains
 * ({@code SMB2_FLAGS_RELATED_OPERATIONS}), SPNEGO/NTLMv2 authentication + AES-128-CMAC /
 * HMAC-SHA256 signing, {@code FSCTL_VALIDATE_NEGOTIATE_INFO}, Apple's {@code AAPL} Create Context
 * extension ({@code kAAPL_SERVER_QUERY} advertising Time Machine &amp; macOS capabilities), and
 * {@code F_FULLFSYNC} durability via {@code SMB2_FLUSH}, mapping every filesystem operation 1-to-1
 * onto the untouched S3 application layer via {@link TimeMachineS3Bridge}.</p>
 */
final class TimeMachineSmbProtocolDispatcher {

    // NTSTATUS codes
    static final int STATUS_SUCCESS = 0x00000000;
    static final int STATUS_NO_MORE_FILES = 0x80000006;
    static final int STATUS_BUFFER_OVERFLOW = 0x80000005;
    static final int STATUS_INVALID_PARAMETER = 0xC000000D;
    static final int STATUS_NO_SUCH_FILE = 0xC000000F;
    static final int STATUS_END_OF_FILE = 0xC0000011;
    static final int STATUS_MORE_PROCESSING_REQUIRED = 0xC0000016;
    static final int STATUS_ACCESS_DENIED = 0xC0000022;
    static final int STATUS_OBJECT_NAME_INVALID = 0xC0000033;
    static final int STATUS_OBJECT_NAME_NOT_FOUND = 0xC0000034;
    static final int STATUS_OBJECT_NAME_COLLISION = 0xC0000035;
    static final int STATUS_OBJECT_PATH_NOT_FOUND = 0xC000003A;
    static final int STATUS_SHARING_VIOLATION = 0xC0000043;
    static final int STATUS_LOGON_FAILURE = 0xC000006D;
    static final int STATUS_FILE_IS_A_DIRECTORY = 0xC00000BA;
    static final int STATUS_NOT_SUPPORTED = 0xC00000BB;
    static final int STATUS_NETWORK_NAME_DELETED = 0xC00000C9;
    static final int STATUS_BAD_NETWORK_NAME = 0xC00000CC;
    static final int STATUS_DIRECTORY_NOT_EMPTY = 0xC0000101;
    static final int STATUS_NOT_A_DIRECTORY = 0xC0000103;
    static final int STATUS_FILE_CLOSED = 0xC0000128;
    static final int STATUS_FS_DRIVER_REQUIRED = 0xC000019C;
    static final int STATUS_USER_SESSION_DELETED = 0xC0000203;

    // SMB2 commands
    private static final int SMB2_NEGOTIATE = 0x0000;
    private static final int SMB2_SESSION_SETUP = 0x0001;
    private static final int SMB2_LOGOFF = 0x0002;
    private static final int SMB2_TREE_CONNECT = 0x0003;
    private static final int SMB2_TREE_DISCONNECT = 0x0004;
    private static final int SMB2_CREATE = 0x0005;
    private static final int SMB2_CLOSE = 0x0006;
    private static final int SMB2_FLUSH = 0x0007;
    private static final int SMB2_READ = 0x0008;
    private static final int SMB2_WRITE = 0x0009;
    private static final int SMB2_LOCK = 0x000A;
    private static final int SMB2_IOCTL = 0x000B;
    private static final int SMB2_CANCEL = 0x000C;
    private static final int SMB2_ECHO = 0x000D;
    private static final int SMB2_QUERY_DIRECTORY = 0x000E;
    private static final int SMB2_CHANGE_NOTIFY = 0x000F;
    private static final int SMB2_QUERY_INFO = 0x0010;
    private static final int SMB2_SET_INFO = 0x0011;

    private static final int SMB2_FLAGS_SERVER_TO_REDIRECTOR = 0x00000001;
    private static final int SMB2_FLAGS_RELATED_OPERATIONS = 0x00000004;
    private static final int SMB2_FLAGS_SIGNED = 0x00000008;

    private static final int FILE_ATTRIBUTE_DIRECTORY = 0x00000010;
    private static final int FILE_ATTRIBUTE_ARCHIVE = 0x00000020;
    private static final int FILE_ATTRIBUTE_NORMAL = 0x00000080;

    private static final long WINDOWS_EPOCH_DIFF_MILLIS = 11644473600000L;

    // Apple AAPL constants (Apple Time Machine over SMB Specification)
    static final int AAPL_SERVER_QUERY = 1;
    static final long AAPL_BIT_SERVER_CAPS = 0x01L;
    static final long AAPL_BIT_VOLUME_CAPS = 0x02L;
    static final long AAPL_BIT_MODEL_INFO = 0x04L;
    static final long AAPL_SUPPORTS_READ_DIR_ATTR = 0x01L;
    static final long AAPL_SUPPORTS_OSX_COPYFILE = 0x02L;
    static final long AAPL_UNIX_BASED = 0x04L;
    static final long AAPL_VOLUME_SUPPORT_RESOLVE_ID = 0x01L;
    static final long AAPL_VOLUME_CASE_SENSITIVE = 0x02L;
    static final long AAPL_SUPPORTS_FULL_SYNC = 0x40L;

    private final TimeMachineS3Bridge s3Bridge;
    private final LocalCredentialStorePort credentialStorePort;
    private final boolean securityEnabled;
    private final TimeMachineProperties properties;
    private final Clock clock;
    private final byte[] serverGuid16;
    private final long serverStartFileTime;

    private final AtomicLong nextSessionId = new AtomicLong(0x1000L);
    private final AtomicInteger nextTreeId = new AtomicInteger(1);
    private final AtomicLong nextVolatileFileId = new AtomicLong(1L);
    private final ConcurrentHashMap<String, DetachedDurableHandle> detachedDurableHandles =
            new ConcurrentHashMap<>();

    private record DetachedDurableHandle(OpenHandle handle, long expiresAtMillis) {}

    TimeMachineSmbProtocolDispatcher(
            TimeMachineS3Bridge s3Bridge,
            LocalCredentialStorePort credentialStorePort,
            boolean securityEnabled,
            TimeMachineProperties properties,
            Clock clock) {
        this.s3Bridge = Objects.requireNonNull(s3Bridge, "s3Bridge must not be null");
        this.credentialStorePort = credentialStorePort;
        this.securityEnabled = securityEnabled;
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        UUID guid = UUID.nameUUIDFromBytes(("magrathea-tm-smb:" + properties.getServerName())
                .getBytes(StandardCharsets.UTF_8));
        ByteBuffer gb = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN);
        gb.putLong(guid.getMostSignificantBits());
        gb.putLong(guid.getLeastSignificantBits());
        this.serverGuid16 = gb.array();
        this.serverStartFileTime = toFileTime(clock.instant());
    }

    static final class ConnectionContext {
        private final TimeMachineSmbProtocolDispatcher owner;
        volatile int negotiatedDialect = TimeMachineCryptoSupport.DIALECT_SMB_3_0_2;
        volatile int serverCapabilities = 0x00000004; // SMB2_GLOBAL_CAP_LARGE_MTU
        volatile int serverSecurityMode = 0x0001;     // SMB2_NEGOTIATE_SIGNING_ENABLED
        volatile boolean aaplNegotiated = false;
        volatile byte[] preauthHash64 = new byte[64];

        final ConcurrentHashMap<Long, SessionState> sessions = new ConcurrentHashMap<>();

        ConnectionContext(TimeMachineSmbProtocolDispatcher owner) {
            this.owner = owner;
        }

        void closeAllHandles() {
            owner.detachOrCleanupOnDisconnect(sessions);
            sessions.clear();
        }
    }

    private static final class SessionState {
        final long sessionId;
        volatile byte[] serverChallenge8;
        volatile byte[] preauthHash64;
        volatile AuthenticatedIdentity identity;
        volatile byte[] signingKey16;
        volatile boolean guestOrDev;
        final ConcurrentHashMap<Integer, TreeState> trees = new ConcurrentHashMap<>();
        final ConcurrentHashMap<Long, OpenHandle> handles = new ConcurrentHashMap<>();

        SessionState(long sessionId) {
            this.sessionId = sessionId;
        }

        void cleanupAllHandles() {
            handles.values().forEach(OpenHandle::deleteTempQuietly);
            handles.clear();
            trees.clear();
        }
    }

    private record TreeState(int treeId, String shareName, boolean ipcShare) {}

    private static final class OpenHandle {
        final long persistentId;
        volatile long volatileId;
        volatile int treeId;
        final String bucket;
        volatile String relativeKey;
        final String streamName; // non-null for Alternate Data Streams (:AFP_AfpInfo:$DATA, etc.)
        final boolean directory;
        final boolean exclusiveCreate;
        volatile boolean deleteOnClose;
        volatile long logicalSize;
        volatile Instant mtime;
        volatile Map<String, String> existingMetadata;
        volatile Path stagingFile;
        volatile boolean stagingInitialized;
        volatile boolean durableGranted;
        volatile String durableKey;
        volatile String ownerPrincipal;
        final AtomicBoolean dirty = new AtomicBoolean(false);
        final AtomicBoolean committedAtLeastOnce = new AtomicBoolean(false);

        // Directory enumeration cursor
        volatile List<DirEnumItem> cachedDirListing;
        volatile String cachedDirPattern;
        volatile int dirCursorIndex;

        OpenHandle(
                long persistentId,
                long volatileId,
                int treeId,
                String bucket,
                String relativeKey,
                String streamName,
                boolean directory,
                boolean exclusiveCreate,
                boolean deleteOnClose,
                long logicalSize,
                Instant mtime,
                Map<String, String> existingMetadata) {
            this.persistentId = persistentId;
            this.volatileId = volatileId;
            this.treeId = treeId;
            this.bucket = bucket;
            this.relativeKey = relativeKey;
            this.streamName = streamName;
            this.directory = directory;
            this.exclusiveCreate = exclusiveCreate;
            this.deleteOnClose = deleteOnClose;
            this.logicalSize = logicalSize;
            this.mtime = mtime;
            this.existingMetadata = existingMetadata == null ? Map.of() : Map.copyOf(existingMetadata);
        }

        void deleteTempQuietly() {
            Path p = stagingFile;
            if (p != null) {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            }
        }
    }

    private record DirEnumItem(String name, boolean directory, long sizeBytes, Instant mtime, long fileId) {}

    private static final class CompoundChainState {
        long lastSessionId = 0L;
        int lastTreeId = 0;
        long lastPersistentFileId = -1L;
        long lastVolatileFileId = -1L;
        int lastStatus = STATUS_SUCCESS;
    }

    private record PduOutcome(
            int status,
            int command,
            int flags,
            long messageId,
            int treeId,
            long sessionId,
            byte[] body,
            byte[] signingKey16,
            boolean forceSign) {}

    ConnectionContext newConnectionContext() {
        return new ConnectionContext(this);
    }

    void clearDetachedHandles() {
        for (String key : new ArrayList<>(detachedDurableHandles.keySet())) {
            DetachedDurableHandle removed = detachedDurableHandles.remove(key);
            if (removed != null) {
                removed.handle().deleteTempQuietly();
            }
        }
    }

    private void evictExpiredDetachedHandles() {
        long now = clock.millis();
        for (Map.Entry<String, DetachedDurableHandle> e : detachedDurableHandles.entrySet()) {
            if (now > e.getValue().expiresAtMillis()) {
                if (detachedDurableHandles.remove(e.getKey(), e.getValue())) {
                    e.getValue().handle().deleteTempQuietly();
                }
            }
        }
    }

    private void detachOrCleanupOnDisconnect(ConcurrentHashMap<Long, SessionState> disconnectingSessions) {
        evictExpiredDetachedHandles();
        int cap = Math.max(16, properties.getMaxDetachedDurableHandles());
        long ttl = Math.max(1_000L, properties.getDurableHandleTimeoutMillis());
        long expiresAt = clock.millis() + ttl;
        for (SessionState s : disconnectingSessions.values()) {
            for (OpenHandle h : s.handles.values()) {
                if (h.durableGranted
                        && h.durableKey != null
                        && !h.deleteOnClose
                        && !h.directory
                        && detachedDurableHandles.size() < cap) {
                    DetachedDurableHandle prev = detachedDurableHandles.put(
                            h.durableKey, new DetachedDurableHandle(h, expiresAt));
                    if (prev != null && prev.handle() != h) {
                        prev.handle().deleteTempQuietly();
                    }
                } else {
                    h.deleteTempQuietly();
                }
            }
            s.handles.clear();
            s.trees.clear();
        }
    }

    /** Processes one Direct-TCP NetBIOS payload (containing one or a compound chain of SMB2 PDUs). */
    Mono<byte[]> handleNetbiosFrame(ConnectionContext conn, byte[] framePayload) {
        if (framePayload == null || framePayload.length < 4) {
            return Mono.empty();
        }
        // Multi-protocol SMB1 -> SMB2 upgrade support
        if ((framePayload[0] & 0xff) == 0xFF
                && framePayload[1] == 'S'
                && framePayload[2] == 'M'
                && framePayload[3] == 'B') {
            return Mono.just(wrapNetbiosFrame(buildSmb1ToSmb2NegotiateUpgrade(conn)));
        }
        if ((framePayload[0] & 0xff) != 0xFE
                || framePayload[1] != 'S'
                || framePayload[2] != 'M'
                || framePayload[3] != 'B') {
            return Mono.empty();
        }

        List<byte[]> requestPdus = splitCompoundPdus(framePayload);
        CompoundChainState chain = new CompoundChainState();
        return Flux.fromIterable(requestPdus)
                .concatMap(pdu -> processSingleSmb2Pdu(conn, chain, pdu))
                .collectList()
                .map(outcomes -> wrapNetbiosFrame(assembleCompoundResponses(conn, outcomes)));
    }

    private static List<byte[]> splitCompoundPdus(byte[] frame) {
        List<byte[]> pdus = new ArrayList<>(2);
        int off = 0;
        while (off + 64 <= frame.length) {
            int next = ByteBuffer.wrap(frame, off + 20, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
            if (next <= 0 || off + next > frame.length) {
                pdus.add(Arrays.copyOfRange(frame, off, frame.length));
                break;
            }
            pdus.add(Arrays.copyOfRange(frame, off, off + next));
            off += next;
        }
        return pdus;
    }

    private static byte[] assembleCompoundResponses(ConnectionContext conn, List<PduOutcome> outcomes) {
        List<PduOutcome> emitted = outcomes.stream().filter(Objects::nonNull).toList();
        if (emitted.isEmpty()) {
            return new byte[0];
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream(emitted.size() * 160);
        for (int i = 0; i < emitted.size(); i++) {
            PduOutcome o = emitted.get(i);
            boolean last = (i == emitted.size() - 1);
            int rawLen = 64 + o.body().length;
            int paddedLen = last ? rawLen : ((rawLen + 7) & ~7);
            byte[] pduBytes = new byte[paddedLen];
            ByteBuffer hdr = ByteBuffer.wrap(pduBytes).order(ByteOrder.LITTLE_ENDIAN);
            hdr.put(new byte[]{(byte) 0xFE, 'S', 'M', 'B'});
            hdr.putShort((short) 64);
            hdr.putShort((short) 1); // CreditCharge
            hdr.putInt(o.status());
            hdr.putShort((short) o.command());
            hdr.putShort((short) 64); // CreditResponse
            hdr.putInt(o.flags() | SMB2_FLAGS_SERVER_TO_REDIRECTOR);
            hdr.putInt(last ? 0 : paddedLen); // NextCommand
            hdr.putLong(o.messageId());
            hdr.putInt(0); // Reserved
            hdr.putInt(o.treeId());
            hdr.putLong(o.sessionId());
            // Signature [48..64) initially 0
            System.arraycopy(o.body(), 0, pduBytes, 64, o.body().length);

            if (o.signingKey16() != null && (o.forceSign() || (o.flags() & SMB2_FLAGS_SIGNED) != 0)) {
                TimeMachineCryptoSupport.signSmb2PduInPlace(
                        pduBytes, 0, paddedLen, o.signingKey16(), conn.negotiatedDialect);
            }
            if (conn.negotiatedDialect == TimeMachineCryptoSupport.DIALECT_SMB_3_1_1) {
                if (o.command() == SMB2_NEGOTIATE && o.status() == STATUS_SUCCESS) {
                    conn.preauthHash64 = TimeMachineCryptoSupport.sha512Chain(conn.preauthHash64, pduBytes);
                } else if (o.command() == SMB2_SESSION_SETUP && o.status() == STATUS_MORE_PROCESSING_REQUIRED) {
                    SessionState s = conn.sessions.get(o.sessionId());
                    if (s != null && s.preauthHash64 != null) {
                        s.preauthHash64 = TimeMachineCryptoSupport.sha512Chain(s.preauthHash64, pduBytes);
                    }
                }
            }
            out.writeBytes(pduBytes);
        }
        return out.toByteArray();
    }

    private static byte[] wrapNetbiosFrame(byte[] payload) {
        if (payload.length == 0) {
            return payload;
        }
        byte[] framed = new byte[4 + payload.length];
        framed[0] = 0x00;
        framed[1] = (byte) ((payload.length >>> 16) & 0xff);
        framed[2] = (byte) ((payload.length >>> 8) & 0xff);
        framed[3] = (byte) (payload.length & 0xff);
        System.arraycopy(payload, 0, framed, 4, payload.length);
        return framed;
    }

    private byte[] buildSmb1ToSmb2NegotiateUpgrade(ConnectionContext conn) {
        conn.negotiatedDialect = 0x02FF; // SMB 2.??? wildcard upgrade
        byte[] spnego = TimeMachineCryptoSupport.buildNegotiateSpnegoToken();
        ByteBuffer body = ByteBuffer.allocate(64 + spnego.length).order(ByteOrder.LITTLE_ENDIAN);
        body.putShort((short) 65);
        body.putShort((short) conn.serverSecurityMode);
        body.putShort((short) 0x02FF);
        body.putShort((short) 0);
        body.put(serverGuid16);
        body.putInt(conn.serverCapabilities);
        body.putInt(8 * 1024 * 1024);
        body.putInt(8 * 1024 * 1024);
        body.putInt(8 * 1024 * 1024);
        body.putLong(toFileTime(clock.instant()));
        body.putLong(serverStartFileTime);
        body.putShort((short) 128);
        body.putShort((short) spnego.length);
        body.putInt(0);
        body.put(spnego);
        PduOutcome outcome = new PduOutcome(
                STATUS_SUCCESS, SMB2_NEGOTIATE, 0, 0L, 0, 0L, body.array(), null, false);
        return assembleCompoundResponses(conn, List.of(outcome));
    }

    private Mono<PduOutcome> processSingleSmb2Pdu(
            ConnectionContext conn, CompoundChainState chain, byte[] pdu) {
        ByteBuffer hdr = ByteBuffer.wrap(pdu).order(ByteOrder.LITTLE_ENDIAN);
        int command = hdr.getShort(12) & 0xffff;
        int reqFlags = hdr.getInt(16);
        long messageId = hdr.getLong(24);
        int reqTreeId = hdr.getInt(36);
        long reqSessionId = hdr.getLong(40);
        boolean related = (reqFlags & SMB2_FLAGS_RELATED_OPERATIONS) != 0;
        boolean reqSigned = (reqFlags & SMB2_FLAGS_SIGNED) != 0;

        long sessionId = (related && (reqSessionId == 0L || reqSessionId == -1L))
                ? chain.lastSessionId
                : reqSessionId;
        int treeId = (related && (reqTreeId == 0 || reqTreeId == -1))
                ? chain.lastTreeId
                : reqTreeId;

        int respFlags = related ? SMB2_FLAGS_RELATED_OPERATIONS : 0;
        if (reqSigned) {
            respFlags |= SMB2_FLAGS_SIGNED;
        }

        if (command == SMB2_CANCEL) {
            return Mono.empty();
        }
        if (related && chain.lastStatus != STATUS_SUCCESS) {
            SessionState sess = conn.sessions.get(sessionId);
            return Mono.just(errorOutcome(
                    chain.lastStatus, command, respFlags, messageId, treeId, sessionId, sess));
        }

        final int fTreeId = treeId;
        final long fSessionId = sessionId;
        final int fRespFlags = respFlags;

        Mono<PduOutcome> dispatched = switch (command) {
            case SMB2_NEGOTIATE -> Mono.just(handleNegotiate(conn, pdu, fRespFlags, messageId));
            case SMB2_SESSION_SETUP -> handleSessionSetup(conn, pdu, fRespFlags, messageId, fSessionId);
            case SMB2_LOGOFF -> Mono.just(handleLogoff(conn, fRespFlags, messageId, fTreeId, fSessionId));
            case SMB2_ECHO -> Mono.just(simple4ByteOutcome(
                    conn.sessions.get(fSessionId), SMB2_ECHO, fRespFlags, messageId, fTreeId, fSessionId));
            case SMB2_TREE_CONNECT -> handleTreeConnect(conn, pdu, fRespFlags, messageId, fSessionId);
            case SMB2_TREE_DISCONNECT -> Mono.just(handleTreeDisconnect(
                    conn, fRespFlags, messageId, fTreeId, fSessionId));
            case SMB2_CREATE -> handleCreate(conn, chain, pdu, fRespFlags, messageId, fTreeId, fSessionId);
            case SMB2_CLOSE -> handleClose(conn, chain, pdu, fRespFlags, messageId, fTreeId, fSessionId, related);
            case SMB2_FLUSH -> handleFlush(conn, chain, pdu, fRespFlags, messageId, fTreeId, fSessionId, related);
            case SMB2_READ -> handleRead(conn, chain, pdu, fRespFlags, messageId, fTreeId, fSessionId, related);
            case SMB2_WRITE -> handleWrite(conn, chain, pdu, fRespFlags, messageId, fTreeId, fSessionId, related);
            case SMB2_LOCK -> Mono.just(simple4ByteOutcome(
                    conn.sessions.get(fSessionId), SMB2_LOCK, fRespFlags, messageId, fTreeId, fSessionId));
            case SMB2_IOCTL -> Mono.just(handleIoctl(
                    conn, chain, pdu, fRespFlags, messageId, fTreeId, fSessionId, related));
            case SMB2_QUERY_DIRECTORY -> handleQueryDirectory(
                    conn, chain, pdu, fRespFlags, messageId, fTreeId, fSessionId, related);
            case SMB2_QUERY_INFO -> handleQueryInfo(
                    conn, chain, pdu, fRespFlags, messageId, fTreeId, fSessionId, related);
            case SMB2_SET_INFO -> handleSetInfo(
                    conn, chain, pdu, fRespFlags, messageId, fTreeId, fSessionId, related);
            case SMB2_CHANGE_NOTIFY -> Mono.just(errorOutcome(
                    STATUS_NOT_SUPPORTED, command, fRespFlags, messageId, fTreeId, fSessionId,
                    conn.sessions.get(fSessionId)));
            default -> Mono.just(errorOutcome(
                    STATUS_NOT_SUPPORTED, command, fRespFlags, messageId, fTreeId, fSessionId,
                    conn.sessions.get(fSessionId)));
        };

        return dispatched
                .doOnNext(out -> {
                    chain.lastSessionId = out.sessionId();
                    chain.lastTreeId = out.treeId();
                    chain.lastStatus = out.status();
                })
                .onErrorResume(err -> {
                    SessionState sess = conn.sessions.get(fSessionId);
                    int st = mapThrowableToNtStatus(err);
                    chain.lastStatus = st;
                    return Mono.just(errorOutcome(st, command, fRespFlags, messageId, fTreeId, fSessionId, sess));
                });
    }

    private PduOutcome handleNegotiate(ConnectionContext conn, byte[] pdu, int respFlags, long messageId) {
        if (pdu.length < 64 + 36) {
            return errorOutcome(STATUS_INVALID_PARAMETER, SMB2_NEGOTIATE, respFlags, messageId, 0, 0L, null);
        }
        ByteBuffer bb = ByteBuffer.wrap(pdu).order(ByteOrder.LITTLE_ENDIAN);
        int dialectCount = bb.getShort(64 + 2) & 0xffff;
        int clientSecMode = bb.getShort(64 + 4) & 0xffff;
        List<Integer> offered = new ArrayList<>(dialectCount);
        for (int i = 0; i < dialectCount && 64 + 36 + i * 2 + 2 <= pdu.length; i++) {
            offered.add(bb.getShort(64 + 36 + i * 2) & 0xffff);
        }

        int selected;
        if (offered.contains(TimeMachineCryptoSupport.DIALECT_SMB_3_1_1)) {
            selected = TimeMachineCryptoSupport.DIALECT_SMB_3_1_1;
        } else if (offered.contains(TimeMachineCryptoSupport.DIALECT_SMB_3_0_2)) {
            selected = TimeMachineCryptoSupport.DIALECT_SMB_3_0_2;
        } else if (offered.contains(TimeMachineCryptoSupport.DIALECT_SMB_3_0)) {
            selected = TimeMachineCryptoSupport.DIALECT_SMB_3_0;
        } else if (offered.contains(TimeMachineCryptoSupport.DIALECT_SMB_2_1)) {
            selected = TimeMachineCryptoSupport.DIALECT_SMB_2_1;
        } else if (offered.contains(TimeMachineCryptoSupport.DIALECT_SMB_2_0_2)) {
            selected = TimeMachineCryptoSupport.DIALECT_SMB_2_0_2;
        } else if (offered.contains(0x02FF)) {
            selected = 0x02FF;
        } else {
            return errorOutcome(STATUS_NOT_SUPPORTED, SMB2_NEGOTIATE, respFlags, messageId, 0, 0L, null);
        }

        conn.negotiatedDialect = selected;
        conn.serverCapabilities = (selected == TimeMachineCryptoSupport.DIALECT_SMB_2_0_2) ? 0 : 0x00000004;
        conn.serverSecurityMode = (clientSecMode & 0x0002) != 0 ? 0x0003 : 0x0001;

        byte[] spnego = TimeMachineCryptoSupport.buildNegotiateSpnegoToken();
        if (selected == TimeMachineCryptoSupport.DIALECT_SMB_3_1_1) {
            conn.preauthHash64 = TimeMachineCryptoSupport.sha512Chain(new byte[64], pdu);
            // Build SMB2_PREAUTH_INTEGRITY_CAPABILITIES (0x0001) with SHA-512 (0x0001) + 32-byte salt
            byte[] salt32 = TimeMachineCryptoSupport.randomBytes(32);
            ByteBuffer preauthCtx = ByteBuffer.allocate(8 + 6 + 32).order(ByteOrder.LITTLE_ENDIAN);
            preauthCtx.putShort((short) 0x0001); // ContextType = SMB2_PREAUTH_INTEGRITY_CAPABILITIES
            preauthCtx.putShort((short) 38);     // DataLength = 2 + 2 + 2 + 32
            preauthCtx.putInt(0);                // Reserved
            preauthCtx.putShort((short) 1);      // HashAlgorithmCount = 1
            preauthCtx.putShort((short) 32);     // SaltLength = 32
            preauthCtx.putShort((short) 0x0001); // SHA-512
            preauthCtx.put(salt32);
            byte[] ctxBytes = preauthCtx.array();

            int afterSpnego = 64 + spnego.length;
            int pad = (8 - (afterSpnego & 7)) & 7;
            int negCtxOffsetFromHeader = 64 + afterSpnego + pad;
            ByteBuffer body = ByteBuffer.allocate(afterSpnego + pad + ctxBytes.length).order(ByteOrder.LITTLE_ENDIAN);
            body.putShort((short) 65);
            body.putShort((short) conn.serverSecurityMode);
            body.putShort((short) selected);
            body.putShort((short) 1); // NegotiateContextCount = 1
            body.put(serverGuid16);
            body.putInt(conn.serverCapabilities);
            body.putInt(8 * 1024 * 1024);
            body.putInt(8 * 1024 * 1024);
            body.putInt(8 * 1024 * 1024);
            body.putLong(toFileTime(clock.instant()));
            body.putLong(serverStartFileTime);
            body.putShort((short) 128);
            body.putShort((short) spnego.length);
            body.putInt(negCtxOffsetFromHeader); // NegotiateContextOffset
            body.put(spnego);
            body.position(afterSpnego + pad);
            body.put(ctxBytes);
            return new PduOutcome(STATUS_SUCCESS, SMB2_NEGOTIATE, respFlags, messageId, 0, 0L, body.array(), null, false);
        }

        ByteBuffer body = ByteBuffer.allocate(64 + spnego.length).order(ByteOrder.LITTLE_ENDIAN);
        body.putShort((short) 65);
        body.putShort((short) conn.serverSecurityMode);
        body.putShort((short) selected);
        body.putShort((short) 0);
        body.put(serverGuid16);
        body.putInt(conn.serverCapabilities);
        body.putInt(8 * 1024 * 1024);
        body.putInt(8 * 1024 * 1024);
        body.putInt(8 * 1024 * 1024);
        body.putLong(toFileTime(clock.instant()));
        body.putLong(serverStartFileTime);
        body.putShort((short) 128);
        body.putShort((short) spnego.length);
        body.putInt(0);
        body.put(spnego);
        return new PduOutcome(STATUS_SUCCESS, SMB2_NEGOTIATE, respFlags, messageId, 0, 0L, body.array(), null, false);
    }

    private Mono<PduOutcome> handleSessionSetup(
            ConnectionContext conn, byte[] pdu, int respFlags, long messageId, long reqSessionId) {
        if (pdu.length < 64 + 24) {
            return Mono.just(errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_SESSION_SETUP, respFlags, messageId, 0, reqSessionId, null));
        }
        ByteBuffer bb = ByteBuffer.wrap(pdu).order(ByteOrder.LITTLE_ENDIAN);
        int clientSecMode = bb.get(64 + 3) & 0xff;
        int secOff = bb.getShort(64 + 12) & 0xffff;
        int secLen = bb.getShort(64 + 14) & 0xffff;
        byte[] secBlob = (secLen > 0 && secOff >= 64 && secOff + secLen <= pdu.length)
                ? Arrays.copyOfRange(pdu, secOff, secOff + secLen)
                : new byte[0];

        long sid = reqSessionId != 0L ? reqSessionId : nextSessionId.getAndIncrement();
        SessionState session = conn.sessions.computeIfAbsent(sid, id -> {
            SessionState created = new SessionState(id);
            if (conn.negotiatedDialect == TimeMachineCryptoSupport.DIALECT_SMB_3_1_1) {
                created.preauthHash64 = Arrays.copyOf(conn.preauthHash64, 64);
            }
            return created;
        });
        if (conn.negotiatedDialect == TimeMachineCryptoSupport.DIALECT_SMB_3_1_1 && session.preauthHash64 != null) {
            session.preauthHash64 = TimeMachineCryptoSupport.sha512Chain(session.preauthHash64, pdu);
        }

        byte[] ntlm = TimeMachineCryptoSupport.extractNtlmsspToken(secBlob);
        if (ntlm == null) {
            if (properties.isDeveloperProfileEnabled() || !securityEnabled) {
                session.identity = AuthenticatedIdentity.developerProfile(
                        new PrincipalId(properties.getDeveloperPrincipal()),
                        "Time Machine Developer Session",
                        clock.instant());
                session.guestOrDev = true;
                byte[] accept = TimeMachineCryptoSupport.buildAcceptCompletedSpnegoResponse();
                return Mono.just(buildSessionSetupOutcome(
                        STATUS_SUCCESS, respFlags, messageId, sid, 0x0001, accept, null, false));
            }
            conn.sessions.remove(sid);
            return Mono.just(errorOutcome(
                    STATUS_LOGON_FAILURE, SMB2_SESSION_SETUP, respFlags, messageId, 0, sid, null));
        }

        int msgType = TimeMachineCryptoSupport.ntlmMessageType(ntlm);
        if (msgType == 1) {
            session.serverChallenge8 = TimeMachineCryptoSupport.randomChallenge8();
            byte[] type2 = TimeMachineCryptoSupport.buildNtlmType2Challenge(
                    ntlm, session.serverChallenge8, properties.getServerName(), toFileTime(clock.instant()));
            byte[] spnegoResp = TimeMachineCryptoSupport.buildChallengeSpnegoResponse(type2);
            return Mono.just(buildSessionSetupOutcome(
                    STATUS_MORE_PROCESSING_REQUIRED, respFlags, messageId, sid, 0, spnegoResp, null, false));
        }
        if (msgType != 3 || session.serverChallenge8 == null) {
            conn.sessions.remove(sid);
            return Mono.just(errorOutcome(
                    STATUS_LOGON_FAILURE, SMB2_SESSION_SETUP, respFlags, messageId, 0, sid, null));
        }

        TimeMachineCryptoSupport.NtlmType3Parsed type3 = TimeMachineCryptoSupport.parseNtlmType3(ntlm);
        if (type3 == null || type3.userName().isBlank()) {
            if (properties.isDeveloperProfileEnabled() || !securityEnabled) {
                session.identity = AuthenticatedIdentity.developerProfile(
                        new PrincipalId(properties.getDeveloperPrincipal()),
                        "Time Machine Guest Developer Session",
                        clock.instant());
                session.guestOrDev = true;
                byte[] accept = TimeMachineCryptoSupport.buildAcceptCompletedSpnegoResponse();
                return Mono.just(buildSessionSetupOutcome(
                        STATUS_SUCCESS, respFlags, messageId, sid, 0x0001, accept, null, false));
            }
            conn.sessions.remove(sid);
            return Mono.just(errorOutcome(
                    STATUS_LOGON_FAILURE, SMB2_SESSION_SETUP, respFlags, messageId, 0, sid, null));
        }

        if (credentialStorePort == null) {
            conn.sessions.remove(sid);
            return Mono.just(errorOutcome(
                    STATUS_LOGON_FAILURE, SMB2_SESSION_SETUP, respFlags, messageId, 0, sid, null));
        }

        Instant now = clock.instant();
        boolean signFinalSetup = (clientSecMode & 0x03) != 0 || (conn.serverSecurityMode & 0x02) != 0;
        return credentialStorePort.findByUsername(type3.userName())
                .filter(rec -> rec.isActiveAt(now))
                .map(rec -> {
                    byte[] ntHash = TimeMachineCryptoSupport.extractNtHashFromEncoded(rec.passwordHash());
                    byte[] signingKey = TimeMachineCryptoSupport.verifyNtlmv2AndDeriveSigningKey(
                            type3, ntHash, session.serverChallenge8, conn.negotiatedDialect, session.preauthHash64);
                    if (signingKey == null) {
                        conn.sessions.remove(sid);
                        return errorOutcome(
                                STATUS_LOGON_FAILURE, SMB2_SESSION_SETUP, respFlags, messageId, 0, sid, null);
                    }
                    String principal = rec.principalId().value();
                    session.identity = new AuthenticatedIdentity(
                            rec.principalId(),
                            CallerType.HUMAN,
                            IdentityProvenance.LOCAL,
                            Optional.empty(),
                            Optional.empty(),
                            Optional.of(principal),
                            now,
                            Map.of(
                                    "auth.mechanism", "ntlmv2",
                                    "s3.principal", principal,
                                    "s3.accessKey", rec.username()));
                    session.signingKey16 = signingKey;
                    session.guestOrDev = false;
                    byte[] accept = TimeMachineCryptoSupport.buildAcceptCompletedSpnegoResponse();
                    return buildSessionSetupOutcome(
                            STATUS_SUCCESS, respFlags, messageId, sid, 0x0000, accept, signingKey, signFinalSetup);
                })
                .switchIfEmpty(Mono.fromSupplier(() -> {
                    conn.sessions.remove(sid);
                    return errorOutcome(
                            STATUS_LOGON_FAILURE, SMB2_SESSION_SETUP, respFlags, messageId, 0, sid, null);
                }));
    }

    private static PduOutcome buildSessionSetupOutcome(
            int status,
            int respFlags,
            long messageId,
            long sessionId,
            int sessionFlags,
            byte[] spnegoToken,
            byte[] signingKey,
            boolean forceSign) {
        ByteBuffer body = ByteBuffer.allocate(8 + spnegoToken.length).order(ByteOrder.LITTLE_ENDIAN);
        body.putShort((short) 9);
        body.putShort((short) sessionFlags);
        body.putShort((short) (64 + 8));
        body.putShort((short) spnegoToken.length);
        body.put(spnegoToken);
        return new PduOutcome(
                status, SMB2_SESSION_SETUP, respFlags, messageId, 0, sessionId, body.array(), signingKey, forceSign);
    }

    private PduOutcome handleLogoff(
            ConnectionContext conn, int respFlags, long messageId, int treeId, long sessionId) {
        SessionState removed = conn.sessions.remove(sessionId);
        if (removed == null) {
            return errorOutcome(STATUS_USER_SESSION_DELETED, SMB2_LOGOFF, respFlags, messageId, treeId, sessionId, null);
        }
        removed.cleanupAllHandles();
        return simple4ByteOutcome(removed, SMB2_LOGOFF, respFlags, messageId, treeId, sessionId);
    }

    private Mono<PduOutcome> handleTreeConnect(
            ConnectionContext conn, byte[] pdu, int respFlags, long messageId, long sessionId) {
        SessionState session = conn.sessions.get(sessionId);
        if (session == null || session.identity == null) {
            return Mono.just(errorOutcome(
                    STATUS_USER_SESSION_DELETED, SMB2_TREE_CONNECT, respFlags, messageId, 0, sessionId, null));
        }
        if (pdu.length < 64 + 8) {
            return Mono.just(errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_TREE_CONNECT, respFlags, messageId, 0, sessionId, session));
        }
        ByteBuffer bb = ByteBuffer.wrap(pdu).order(ByteOrder.LITTLE_ENDIAN);
        int pathOff = bb.getShort(64 + 4) & 0xffff;
        int pathLen = bb.getShort(64 + 6) & 0xffff;
        if (pathOff < 64 || pathOff + pathLen > pdu.length) {
            return Mono.just(errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_TREE_CONNECT, respFlags, messageId, 0, sessionId, session));
        }
        String unc = new String(pdu, pathOff, pathLen, StandardCharsets.UTF_16LE).trim();
        String share = extractShareFromUnc(unc);
        if (share.isEmpty()) {
            return Mono.just(errorOutcome(
                    STATUS_BAD_NETWORK_NAME, SMB2_TREE_CONNECT, respFlags, messageId, 0, sessionId, session));
        }

        if ("IPC$".equalsIgnoreCase(share)) {
            int tid = nextTreeId.getAndIncrement();
            session.trees.put(tid, new TreeState(tid, "IPC$", true));
            return Mono.just(buildTreeConnectOutcome(session, respFlags, messageId, tid, sessionId, (byte) 0x02));
        }

        return s3Bridge.authorizeAndFindBucket(session.identity, share)
                .map(bucket -> {
                    int tid = nextTreeId.getAndIncrement();
                    session.trees.put(tid, new TreeState(tid, bucket.name(), false));
                    return buildTreeConnectOutcome(session, respFlags, messageId, tid, sessionId, (byte) 0x01);
                })
                .switchIfEmpty(Mono.fromSupplier(() -> errorOutcome(
                        STATUS_BAD_NETWORK_NAME, SMB2_TREE_CONNECT, respFlags, messageId, 0, sessionId, session)));
    }

    private static PduOutcome buildTreeConnectOutcome(
            SessionState session, int respFlags, long messageId, int treeId, long sessionId, byte shareType) {
        ByteBuffer body = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN);
        body.putShort((short) 16);
        body.put(shareType);
        body.put((byte) 0);
        body.putInt(0); // ShareFlags
        body.putInt(0); // Capabilities
        body.putInt(0x001F01FF); // MaximalAccess
        return new PduOutcome(
                STATUS_SUCCESS, SMB2_TREE_CONNECT, respFlags, messageId, treeId, sessionId,
                body.array(), session.signingKey16, false);
    }

    private PduOutcome handleTreeDisconnect(
            ConnectionContext conn, int respFlags, long messageId, int treeId, long sessionId) {
        SessionState session = conn.sessions.get(sessionId);
        if (session == null) {
            return errorOutcome(
                    STATUS_USER_SESSION_DELETED, SMB2_TREE_DISCONNECT, respFlags, messageId, treeId, sessionId, null);
        }
        TreeState removed = session.trees.remove(treeId);
        if (removed == null) {
            return errorOutcome(
                    STATUS_NETWORK_NAME_DELETED, SMB2_TREE_DISCONNECT, respFlags, messageId, treeId, sessionId, session);
        }
        session.handles.values().removeIf(h -> {
            if (h.treeId == treeId) {
                h.deleteTempQuietly();
                return true;
            }
            return false;
        });
        return simple4ByteOutcome(session, SMB2_TREE_DISCONNECT, respFlags, messageId, treeId, sessionId);
    }

    private Mono<PduOutcome> handleCreate(
            ConnectionContext conn,
            CompoundChainState chain,
            byte[] pdu,
            int respFlags,
            long messageId,
            int treeId,
            long sessionId) {
        SessionState session = conn.sessions.get(sessionId);
        if (session == null || session.identity == null) {
            return Mono.just(errorOutcome(
                    STATUS_USER_SESSION_DELETED, SMB2_CREATE, respFlags, messageId, treeId, sessionId, null));
        }
        TreeState tree = session.trees.get(treeId);
        if (tree == null) {
            return Mono.just(errorOutcome(
                    STATUS_NETWORK_NAME_DELETED, SMB2_CREATE, respFlags, messageId, treeId, sessionId, session));
        }
        if (pdu.length < 64 + 56) {
            return Mono.just(errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_CREATE, respFlags, messageId, treeId, sessionId, session));
        }

        ByteBuffer bb = ByteBuffer.wrap(pdu).order(ByteOrder.LITTLE_ENDIAN);
        int createDisposition = bb.getInt(64 + 36);
        int createOptions = bb.getInt(64 + 40);
        int nameOff = bb.getShort(64 + 44) & 0xffff;
        int nameLen = bb.getShort(64 + 46) & 0xffff;
        int ctxOff = bb.getInt(64 + 48);
        int ctxLen = bb.getInt(64 + 52);

        String rawName = (nameLen > 0 && nameOff >= 64 && nameOff + nameLen <= pdu.length)
                ? new String(pdu, nameOff, nameLen, StandardCharsets.UTF_16LE)
                : "";

        if (tree.ipcShare()) {
            long vid = nextVolatileFileId.getAndIncrement();
            OpenHandle ipcHandle = new OpenHandle(
                    vid, vid, treeId, "IPC$", rawName, null, false, false, false, 0L, clock.instant(), Map.of());
            session.handles.put(vid, ipcHandle);
            chain.lastPersistentFileId = vid;
            chain.lastVolatileFileId = vid;
            return Mono.just(buildCreateResponse(
                    session, respFlags, messageId, treeId, sessionId, ipcHandle, 1, new byte[0]));
        }

        // Parse Alternate Data Stream if present (e.g. "Info.plist:AFP_AfpInfo:$DATA")
        String basePath = rawName.replace('\\', '/').trim();
        while (basePath.startsWith("/")) {
            basePath = basePath.substring(1);
        }
        String streamName = null;
        int colonIdx = basePath.indexOf(':');
        if (colonIdx >= 0) {
            String streamPart = basePath.substring(colonIdx + 1);
            basePath = basePath.substring(0, colonIdx);
            int secondColon = streamPart.indexOf(':');
            streamName = secondColon >= 0 ? streamPart.substring(0, secondColon) : streamPart;
            if (streamName.isBlank()) {
                streamName = null;
            }
        }

        final String cleanKey;
        try {
            cleanKey = TimeMachineS3Bridge.stripSlashes(basePath);
        } catch (IllegalArgumentException badPath) {
            return Mono.just(errorOutcome(
                    STATUS_OBJECT_NAME_INVALID, SMB2_CREATE, respFlags, messageId, treeId, sessionId, session));
        }

        // Parse Create Contexts (AAPL, QFid, MxAc, DH2Q/DH2C, DHnQ/DHnC)
        List<CreateContextItem> reqContexts = (ctxLen > 0 && ctxOff >= 64 && ctxOff + ctxLen <= pdu.length)
                ? parseCreateContexts(pdu, ctxOff, ctxLen)
                : List.of();
        List<CreateContextItem> respContexts = new ArrayList<>();
        String dhRequestKey = null;
        CreateContextItem dhResponseItem = null;
        String dhReconnectKey = null;
        long dhReconnectPid = -1L;

        for (CreateContextItem item : reqContexts) {
            if ("AAPL".equals(item.name())) {
                byte[] aaplReply = buildAaplResponseContext(conn, item.data());
                if (aaplReply != null) {
                    respContexts.add(new CreateContextItem("AAPL", aaplReply));
                }
            } else if ("MxAc".equals(item.name())) {
                ByteBuffer mx = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
                mx.putInt(STATUS_SUCCESS);
                mx.putInt(0x001F01FF);
                respContexts.add(new CreateContextItem("MxAc", mx.array()));
            } else if ("QFid".equals(item.name())) {
                respContexts.add(new CreateContextItem("QFid", computeOnDiskFileId32(tree.shareName(), cleanKey)));
            } else if ("DH2Q".equals(item.name()) && item.data().length >= 32) {
                ByteBuffer dhb = ByteBuffer.wrap(item.data()).order(ByteOrder.LITTLE_ENDIAN);
                int reqTimeout = dhb.getInt(0);
                int reqFlags = dhb.getInt(4);
                byte[] createGuid = Arrays.copyOfRange(item.data(), 16, 32);
                dhRequestKey = "v2:" + HexFormat.of().formatHex(createGuid);
                int grantedTimeout = reqTimeout > 0
                        ? (int) Math.min(reqTimeout, properties.getDurableHandleTimeoutMillis())
                        : (int) Math.min(Integer.MAX_VALUE, Math.max(1_000L, properties.getDurableHandleTimeoutMillis()));
                ByteBuffer dhResp = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
                dhResp.putInt(grantedTimeout);
                dhResp.putInt(reqFlags & 0x02);
                dhResponseItem = new CreateContextItem("DH2Q", dhResp.array());
            } else if ("DHnQ".equals(item.name()) && item.data().length >= 16 && dhRequestKey == null) {
                long pidCandidate = deterministicFileId64(tree.shareName(), cleanKey);
                dhRequestKey = "v1:" + tree.shareName() + ":" + pidCandidate;
                dhResponseItem = new CreateContextItem("DHnQ", new byte[8]);
            } else if ("DH2C".equals(item.name()) && item.data().length >= 32) {
                dhReconnectPid = ByteBuffer.wrap(item.data(), 0, 8).order(ByteOrder.LITTLE_ENDIAN).getLong();
                byte[] createGuid = Arrays.copyOfRange(item.data(), 16, 32);
                dhReconnectKey = "v2:" + HexFormat.of().formatHex(createGuid);
            } else if ("DHnC".equals(item.name()) && item.data().length >= 16 && dhReconnectKey == null) {
                dhReconnectPid = ByteBuffer.wrap(item.data(), 0, 8).order(ByteOrder.LITTLE_ENDIAN).getLong();
                dhReconnectKey = "v1:" + tree.shareName() + ":" + dhReconnectPid;
            }
        }

        boolean wantDir = (createOptions & 0x00000001) != 0;
        boolean wantNonDir = (createOptions & 0x00000040) != 0;
        boolean deleteOnClose = (createOptions & 0x00001000) != 0;

        if (dhReconnectKey != null) {
            evictExpiredDetachedHandles();
            DetachedDurableHandle candidate = detachedDurableHandles.get(dhReconnectKey);
            String callerPrincipal = session.identity.principalId().value();
            if (candidate == null
                    || candidate.handle().persistentId != dhReconnectPid
                    || !tree.shareName().equals(candidate.handle().bucket)
                    || !Objects.equals(callerPrincipal, candidate.handle().ownerPrincipal)
                    || (!cleanKey.isEmpty() && !cleanKey.equals(candidate.handle().relativeKey))
                    || !detachedDurableHandles.remove(dhReconnectKey, candidate)) {
                return Mono.just(errorOutcome(
                        STATUS_OBJECT_NAME_NOT_FOUND, SMB2_CREATE, respFlags,
                        messageId, treeId, sessionId, session));
            }
            OpenHandle resumed = candidate.handle();
            long newVid = nextVolatileFileId.getAndIncrement();
            resumed.volatileId = newVid;
            resumed.treeId = treeId;
            session.handles.put(newVid, resumed);
            chain.lastPersistentFileId = resumed.persistentId;
            chain.lastVolatileFileId = newVid;
            return Mono.just(buildCreateResponse(
                    session, respFlags, messageId, treeId, sessionId,
                    resumed, 1 /* FILE_OPENED */, encodeCreateContexts(respContexts)));
        }

        final boolean grantDurable = dhRequestKey != null
                && dhResponseItem != null
                && !wantDir
                && !cleanKey.isEmpty()
                && streamName == null
                && !deleteOnClose;
        final String fDhKey = grantDurable ? dhRequestKey : null;
        if (grantDurable) {
            respContexts.add(dhResponseItem);
        }
        byte[] encodedRespContexts = encodeCreateContexts(respContexts);

        if (streamName != null) {
            final String fStream = streamName;
            return s3Bridge.readStreamXattr(session.identity, tree.shareName(), cleanKey, fStream)
                    .map(Optional::of)
                    .defaultIfEmpty(Optional.empty())
                    .flatMap(optBytes -> {
                        if (optBytes.isEmpty() && createDisposition == 1 /* FILE_OPEN */) {
                            return Mono.just(errorOutcome(
                                    STATUS_OBJECT_NAME_NOT_FOUND, SMB2_CREATE, respFlags,
                                    messageId, treeId, sessionId, session));
                        }
                        byte[] existingBytes = optBytes.orElse(new byte[0]);
                        long vid = nextVolatileFileId.getAndIncrement();
                        long pid = deterministicFileId64(tree.shareName(), cleanKey + ":" + fStream);
                        OpenHandle h = new OpenHandle(
                                pid, vid, treeId, tree.shareName(), cleanKey, fStream,
                                false, false, deleteOnClose,
                                (createDisposition == 0 || createDisposition == 4 || createDisposition == 5)
                                        ? 0L : existingBytes.length,
                                clock.instant(), Map.of());
                        if (existingBytes.length > 0 && h.logicalSize > 0) {
                            try {
                                h.stagingFile = s3Bridge.newHandleTempFile(vid);
                                Files.write(h.stagingFile, existingBytes);
                                h.stagingInitialized = true;
                            } catch (IOException ioe) {
                                return Mono.error(ioe);
                            }
                        }
                        session.handles.put(vid, h);
                        chain.lastPersistentFileId = pid;
                        chain.lastVolatileFileId = vid;
                        int action = optBytes.isPresent() ? 1 : 2;
                        return Mono.just(buildCreateResponse(
                                session, respFlags, messageId, treeId, sessionId, h, action, encodedRespContexts));
                    });
        }

        // Root directory open ("")
        if (cleanKey.isEmpty()) {
            if (wantNonDir) {
                return Mono.just(errorOutcome(
                        STATUS_FILE_IS_A_DIRECTORY, SMB2_CREATE, respFlags, messageId, treeId, sessionId, session));
            }
            long vid = nextVolatileFileId.getAndIncrement();
            long pid = deterministicFileId64(tree.shareName(), "/");
            OpenHandle rootHandle = new OpenHandle(
                    pid, vid, treeId, tree.shareName(), "", null, true, false, false, 0L, clock.instant(), Map.of());
            session.handles.put(vid, rootHandle);
            chain.lastPersistentFileId = pid;
            chain.lastVolatileFileId = vid;
            return Mono.just(buildCreateResponse(
                    session, respFlags, messageId, treeId, sessionId, rootHandle, 1, encodedRespContexts));
        }

        return s3Bridge.stat(session.identity, tree.shareName(), cleanKey)
                .flatMap(st -> {
                    if (st.exists()) {
                        if (createDisposition == 2 /* FILE_CREATE (O_EXCL) */) {
                            return Mono.just(errorOutcome(
                                    STATUS_OBJECT_NAME_COLLISION, SMB2_CREATE, respFlags,
                                    messageId, treeId, sessionId, session));
                        }
                        if (st.directory() && wantNonDir) {
                            return Mono.just(errorOutcome(
                                    STATUS_FILE_IS_A_DIRECTORY, SMB2_CREATE, respFlags,
                                    messageId, treeId, sessionId, session));
                        }
                        if (!st.directory() && wantDir) {
                            return Mono.just(errorOutcome(
                                    STATUS_NOT_A_DIRECTORY, SMB2_CREATE, respFlags,
                                    messageId, treeId, sessionId, session));
                        }
                        boolean truncate = !st.directory()
                                && (createDisposition == 0 || createDisposition == 4 || createDisposition == 5);
                        long vid = nextVolatileFileId.getAndIncrement();
                        long pid = deterministicFileId64(tree.shareName(), cleanKey);
                        OpenHandle h = new OpenHandle(
                                pid,
                                vid,
                                treeId,
                                tree.shareName(),
                                cleanKey,
                                null,
                                st.directory(),
                                false,
                                deleteOnClose,
                                truncate ? 0L : st.sizeBytes(),
                                st.mtime(),
                                st.userMetadata());
                        if (truncate) {
                            h.dirty.set(true);
                            h.stagingInitialized = true;
                        }
                        if (grantDurable && !h.directory) {
                            h.durableGranted = true;
                            h.durableKey = fDhKey;
                            h.ownerPrincipal = session.identity.principalId().value();
                        }
                        session.handles.put(vid, h);
                        chain.lastPersistentFileId = pid;
                        chain.lastVolatileFileId = vid;
                        int createAction = truncate ? 3 /* FILE_OVERWRITTEN */ : 1 /* FILE_OPENED */;
                        return Mono.just(buildCreateResponse(
                                session, respFlags, messageId, treeId, sessionId, h, createAction, encodedRespContexts));
                    }

                    // Target does not exist
                    if (createDisposition == 1 /* FILE_OPEN */ || createDisposition == 4 /* FILE_OVERWRITE */) {
                        return Mono.just(errorOutcome(
                                STATUS_OBJECT_NAME_NOT_FOUND, SMB2_CREATE, respFlags,
                                messageId, treeId, sessionId, session));
                    }

                    long vid = nextVolatileFileId.getAndIncrement();
                    long pid = deterministicFileId64(tree.shareName(), cleanKey);
                    boolean exclusive = (createDisposition == 2 /* FILE_CREATE */);

                    if (wantDir) {
                        return s3Bridge.createDirectoryMarker(session.identity, tree.shareName(), cleanKey)
                                .then(Mono.fromSupplier(() -> {
                                    OpenHandle dirH = new OpenHandle(
                                            pid, vid, treeId, tree.shareName(), cleanKey, null,
                                            true, false, deleteOnClose, 0L, clock.instant(), Map.of());
                                    session.handles.put(vid, dirH);
                                    chain.lastPersistentFileId = pid;
                                    chain.lastVolatileFileId = vid;
                                    return buildCreateResponse(
                                            session, respFlags, messageId, treeId, sessionId,
                                            dirH, 2 /* FILE_CREATED */, encodedRespContexts);
                                }));
                    }

                    OpenHandle fileH = new OpenHandle(
                            pid, vid, treeId, tree.shareName(), cleanKey, null,
                            false, exclusive, deleteOnClose, 0L, clock.instant(), Map.of());
                    fileH.stagingInitialized = true;
                    fileH.dirty.set(true);
                    if (grantDurable) {
                        fileH.durableGranted = true;
                        fileH.durableKey = fDhKey;
                        fileH.ownerPrincipal = session.identity.principalId().value();
                    }

                    if (exclusive) {
                        // Reserve exclusive creation immediately in S3 with If-None-Match: *
                        // so concurrent Time Machine lock opens fail atomically with COLLISION!
                        return s3Bridge.createExclusiveEmptyObject(session.identity, tree.shareName(), cleanKey)
                                .then(Mono.fromSupplier(() -> {
                                    fileH.dirty.set(false);
                                    fileH.committedAtLeastOnce.set(true);
                                    session.handles.put(vid, fileH);
                                    chain.lastPersistentFileId = pid;
                                    chain.lastVolatileFileId = vid;
                                    return buildCreateResponse(
                                            session, respFlags, messageId, treeId, sessionId,
                                            fileH, 2 /* FILE_CREATED */, encodedRespContexts);
                                }))
                                .onErrorResume(ObjectWritePreconditionFailedException.class, e -> Mono.just(
                                        errorOutcome(STATUS_OBJECT_NAME_COLLISION, SMB2_CREATE,
                                                respFlags, messageId, treeId, sessionId, session)));
                    }

                    session.handles.put(vid, fileH);
                    chain.lastPersistentFileId = pid;
                    chain.lastVolatileFileId = vid;
                    return Mono.just(buildCreateResponse(
                            session, respFlags, messageId, treeId, sessionId,
                            fileH, 2 /* FILE_CREATED */, encodedRespContexts));
                });
    }

    private PduOutcome buildCreateResponse(
            SessionState session,
            int respFlags,
            long messageId,
            int treeId,
            long sessionId,
            OpenHandle h,
            int createAction,
            byte[] encodedContexts) {
        int varLen = encodedContexts.length == 0 ? 1 : encodedContexts.length;
        ByteBuffer body = ByteBuffer.allocate(88 + varLen).order(ByteOrder.LITTLE_ENDIAN);
        long ft = toFileTime(h.mtime);
        long alloc = h.directory ? 0L : ((h.logicalSize + 4095L) & ~4095L);
        int attrs = h.directory ? FILE_ATTRIBUTE_DIRECTORY : FILE_ATTRIBUTE_ARCHIVE;
        body.putShort((short) 89);
        body.put((byte) 0); // OplockLevel
        body.put((byte) 0); // Flags
        body.putInt(createAction);
        body.putLong(ft);
        body.putLong(ft);
        body.putLong(ft);
        body.putLong(ft);
        body.putLong(alloc);
        body.putLong(h.directory ? 0L : h.logicalSize);
        body.putInt(attrs);
        body.putInt(0);
        body.putLong(h.persistentId);
        body.putLong(h.volatileId);
        if (encodedContexts.length > 0) {
            body.putInt(64 + 88);
            body.putInt(encodedContexts.length);
            body.put(encodedContexts);
        } else {
            body.putInt(0);
            body.putInt(0);
            body.put((byte) 0);
        }
        return new PduOutcome(
                STATUS_SUCCESS, SMB2_CREATE, respFlags, messageId, treeId, sessionId,
                body.array(), session.signingKey16, false);
    }

    private Mono<PduOutcome> handleWrite(
            ConnectionContext conn,
            CompoundChainState chain,
            byte[] pdu,
            int respFlags,
            long messageId,
            int treeId,
            long sessionId,
            boolean related) {
        SessionState session = conn.sessions.get(sessionId);
        if (session == null || session.identity == null) {
            return Mono.just(errorOutcome(
                    STATUS_USER_SESSION_DELETED, SMB2_WRITE, respFlags, messageId, treeId, sessionId, null));
        }
        if (pdu.length < 64 + 48) {
            return Mono.just(errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_WRITE, respFlags, messageId, treeId, sessionId, session));
        }
        ByteBuffer bb = ByteBuffer.wrap(pdu).order(ByteOrder.LITTLE_ENDIAN);
        int dataOff = bb.getShort(64 + 2) & 0xffff;
        int writeLen = bb.getInt(64 + 4);
        long writeOffset = bb.getLong(64 + 8);
        OpenHandle h = resolveHandle(session, chain, bb, 64 + 16, related);
        if (h == null) {
            return Mono.just(errorOutcome(
                    STATUS_FILE_CLOSED, SMB2_WRITE, respFlags, messageId, treeId, sessionId, session));
        }
        if (h.directory) {
            return Mono.just(errorOutcome(
                    STATUS_FILE_IS_A_DIRECTORY, SMB2_WRITE, respFlags, messageId, treeId, sessionId, session));
        }
        if (writeLen < 0 || dataOff < 64 || dataOff + writeLen > pdu.length) {
            return Mono.just(errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_WRITE, respFlags, messageId, treeId, sessionId, session));
        }

        byte[] chunk = Arrays.copyOfRange(pdu, dataOff, dataOff + writeLen);
        return ensureStagingFileMaterialized(h)
                .flatMap(stagingPath -> Mono.fromCallable(() -> {
                    Files.createDirectories(stagingPath.getParent());
                    try (FileChannel ch = FileChannel.open(
                            stagingPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
                        ByteBuffer wb = ByteBuffer.wrap(chunk);
                        long pos = writeOffset;
                        while (wb.hasRemaining()) {
                            pos += ch.write(wb, pos);
                        }
                    }
                    h.logicalSize = Math.max(h.logicalSize, writeOffset + chunk.length);
                    h.mtime = clock.instant();
                    h.dirty.set(true);
                    ByteBuffer body = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN);
                    body.putShort((short) 17);
                    body.putShort((short) 0);
                    body.putInt(chunk.length);
                    body.putInt(0);
                    body.putInt(0);
                    return new PduOutcome(
                            STATUS_SUCCESS, SMB2_WRITE, respFlags, messageId, treeId, sessionId,
                            body.array(), session.signingKey16, false);
                }).subscribeOn(TimeMachineS3Bridge.STAGE_SCHEDULER));
    }

    private Mono<PduOutcome> handleFlush(
            ConnectionContext conn,
            CompoundChainState chain,
            byte[] pdu,
            int respFlags,
            long messageId,
            int treeId,
            long sessionId,
            boolean related) {
        SessionState session = conn.sessions.get(sessionId);
        if (session == null || session.identity == null) {
            return Mono.just(errorOutcome(
                    STATUS_USER_SESSION_DELETED, SMB2_FLUSH, respFlags, messageId, treeId, sessionId, null));
        }
        if (pdu.length < 64 + 24) {
            return Mono.just(errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_FLUSH, respFlags, messageId, treeId, sessionId, session));
        }
        ByteBuffer bb = ByteBuffer.wrap(pdu).order(ByteOrder.LITTLE_ENDIAN);
        OpenHandle h = resolveHandle(session, chain, bb, 64 + 8, related);
        if (h == null) {
            return Mono.just(errorOutcome(
                    STATUS_FILE_CLOSED, SMB2_FLUSH, respFlags, messageId, treeId, sessionId, session));
        }
        // Apple Time Machine F_FULLFSYNC contract: commit dirty bytes durably to S3 BEFORE replying!
        return flushDirtyHandleToS3(session, h)
                .thenReturn(simple4ByteOutcome(session, SMB2_FLUSH, respFlags, messageId, treeId, sessionId));
    }

    private Mono<PduOutcome> handleClose(
            ConnectionContext conn,
            CompoundChainState chain,
            byte[] pdu,
            int respFlags,
            long messageId,
            int treeId,
            long sessionId,
            boolean related) {
        SessionState session = conn.sessions.get(sessionId);
        if (session == null || session.identity == null) {
            return Mono.just(errorOutcome(
                    STATUS_USER_SESSION_DELETED, SMB2_CLOSE, respFlags, messageId, treeId, sessionId, null));
        }
        if (pdu.length < 64 + 24) {
            return Mono.just(errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_CLOSE, respFlags, messageId, treeId, sessionId, session));
        }
        ByteBuffer bb = ByteBuffer.wrap(pdu).order(ByteOrder.LITTLE_ENDIAN);
        int closeFlags = bb.getShort(64 + 2) & 0xffff;
        OpenHandle h = resolveHandle(session, chain, bb, 64 + 8, related);
        if (h == null) {
            return Mono.just(errorOutcome(
                    STATUS_FILE_CLOSED, SMB2_CLOSE, respFlags, messageId, treeId, sessionId, session));
        }
        session.handles.remove(h.volatileId);

        Mono<Void> finishAction;
        if ("IPC$".equals(h.bucket)) {
            finishAction = Mono.empty();
        } else if (h.deleteOnClose) {
            finishAction = h.relativeKey.isEmpty()
                    ? Mono.empty()
                    : s3Bridge.delete(session.identity, h.bucket, h.relativeKey);
        } else {
            finishAction = flushDirtyHandleToS3(session, h);
        }

        return finishAction
                .doFinally(sig -> h.deleteTempQuietly())
                .then(Mono.fromSupplier(() -> {
                    ByteBuffer body = ByteBuffer.allocate(60).order(ByteOrder.LITTLE_ENDIAN);
                    body.putShort((short) 60);
                    boolean postQuery = (closeFlags & 0x0001) != 0 && !h.deleteOnClose;
                    body.putShort((short) (postQuery ? 0x0001 : 0x0000));
                    body.putInt(0);
                    if (postQuery) {
                        long ft = toFileTime(h.mtime);
                        body.putLong(ft);
                        body.putLong(ft);
                        body.putLong(ft);
                        body.putLong(ft);
                        body.putLong(h.directory ? 0L : ((h.logicalSize + 4095L) & ~4095L));
                        body.putLong(h.directory ? 0L : h.logicalSize);
                        body.putInt(h.directory ? FILE_ATTRIBUTE_DIRECTORY : FILE_ATTRIBUTE_ARCHIVE);
                    } else {
                        body.position(60);
                    }
                    return new PduOutcome(
                            STATUS_SUCCESS, SMB2_CLOSE, respFlags, messageId, treeId, sessionId,
                            body.array(), session.signingKey16, false);
                }));
    }

    private Mono<Void> flushDirtyHandleToS3(SessionState session, OpenHandle h) {
        if (h.directory || "IPC$".equals(h.bucket) || !h.dirty.compareAndSet(true, false)) {
            return Mono.empty();
        }
        if (h.streamName != null) {
            return Mono.fromCallable(() -> {
                        if (h.stagingFile != null && Files.exists(h.stagingFile)) {
                            byte[] all = Files.readAllBytes(h.stagingFile);
                            return h.logicalSize < all.length
                                    ? Arrays.copyOf(all, (int) h.logicalSize)
                                    : all;
                        }
                        return new byte[0];
                    })
                    .subscribeOn(TimeMachineS3Bridge.STAGE_SCHEDULER)
                    .flatMap(bytes -> s3Bridge.writeStreamXattr(
                            session.identity, h.bucket, h.relativeKey, h.streamName, bytes));
        }
        return ensureStagingFileCreated(h)
                .flatMap(file -> {
                    boolean enforceExcl = h.exclusiveCreate && !h.committedAtLeastOnce.get();
                    return s3Bridge.commitStagedFile(
                                    session.identity,
                                    h.bucket,
                                    h.relativeKey,
                                    file,
                                    h.logicalSize,
                                    enforceExcl,
                                    h.existingMetadata)
                            .doOnNext(saved -> h.committedAtLeastOnce.set(true))
                            .then();
                });
    }

    private Mono<Path> ensureStagingFileMaterialized(OpenHandle h) {
        if (h.stagingInitialized) {
            return ensureStagingFileCreated(h);
        }
        return Mono.fromCallable(() -> {
                    if (h.stagingFile == null) {
                        h.stagingFile = s3Bridge.newHandleTempFile(h.volatileId);
                    }
                    return h.stagingFile;
                })
                .subscribeOn(TimeMachineS3Bridge.STAGE_SCHEDULER)
                .flatMap(target -> {
                    if (h.logicalSize <= 0L) {
                        h.stagingInitialized = true;
                        return ensureStagingFileCreated(h);
                    }
                    return s3Bridge.materializeExistingToStagingFile(h.bucket, h.relativeKey, target)
                            .doOnNext(p -> h.stagingInitialized = true);
                });
    }

    private Mono<Path> ensureStagingFileCreated(OpenHandle h) {
        return Mono.fromCallable(() -> {
            if (h.stagingFile == null) {
                h.stagingFile = s3Bridge.newHandleTempFile(h.volatileId);
            }
            Files.createDirectories(h.stagingFile.getParent());
            if (!Files.exists(h.stagingFile)) {
                Files.createFile(h.stagingFile);
            }
            try (FileChannel ch = FileChannel.open(h.stagingFile, StandardOpenOption.WRITE)) {
                if (ch.size() > h.logicalSize) {
                    ch.truncate(h.logicalSize);
                }
            }
            return h.stagingFile;
        }).subscribeOn(TimeMachineS3Bridge.STAGE_SCHEDULER);
    }

    private Mono<PduOutcome> handleRead(
            ConnectionContext conn,
            CompoundChainState chain,
            byte[] pdu,
            int respFlags,
            long messageId,
            int treeId,
            long sessionId,
            boolean related) {
        SessionState session = conn.sessions.get(sessionId);
        if (session == null || session.identity == null) {
            return Mono.just(errorOutcome(
                    STATUS_USER_SESSION_DELETED, SMB2_READ, respFlags, messageId, treeId, sessionId, null));
        }
        if (pdu.length < 64 + 48) {
            return Mono.just(errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_READ, respFlags, messageId, treeId, sessionId, session));
        }
        ByteBuffer bb = ByteBuffer.wrap(pdu).order(ByteOrder.LITTLE_ENDIAN);
        int readLen = bb.getInt(64 + 4);
        long readOff = bb.getLong(64 + 8);
        OpenHandle h = resolveHandle(session, chain, bb, 64 + 16, related);
        if (h == null) {
            return Mono.just(errorOutcome(
                    STATUS_FILE_CLOSED, SMB2_READ, respFlags, messageId, treeId, sessionId, session));
        }
        if (h.directory) {
            return Mono.just(errorOutcome(
                    STATUS_FILE_IS_A_DIRECTORY, SMB2_READ, respFlags, messageId, treeId, sessionId, session));
        }
        if (readOff >= h.logicalSize) {
            return Mono.just(errorOutcome(
                    STATUS_END_OF_FILE, SMB2_READ, respFlags, messageId, treeId, sessionId, session));
        }
        int cappedLen = (int) Math.min(Math.min(readLen, 8 * 1024 * 1024), h.logicalSize - readOff);

        Mono<byte[]> readMono;
        if (h.streamName != null && !h.stagingInitialized) {
            readMono = s3Bridge.readStreamXattr(session.identity, h.bucket, h.relativeKey, h.streamName)
                    .map(all -> readOff >= all.length
                            ? new byte[0]
                            : Arrays.copyOfRange(all, (int) readOff, (int) Math.min(all.length, readOff + cappedLen)))
                    .defaultIfEmpty(new byte[0]);
        } else if (h.stagingInitialized && h.stagingFile != null && Files.exists(h.stagingFile)) {
            readMono = Mono.fromCallable(() -> {
                byte[] dst = new byte[cappedLen];
                try (FileChannel ch = FileChannel.open(h.stagingFile, StandardOpenOption.READ)) {
                    ByteBuffer rb = ByteBuffer.wrap(dst);
                    long pos = readOff;
                    while (rb.hasRemaining()) {
                        int r = ch.read(rb, pos);
                        if (r <= 0) {
                            break;
                        }
                        pos += r;
                    }
                }
                return dst;
            }).subscribeOn(TimeMachineS3Bridge.STAGE_SCHEDULER);
        } else {
            readMono = s3Bridge.readRange(session.identity, h.bucket, h.relativeKey, readOff, cappedLen)
                    .defaultIfEmpty(new byte[0]);
        }

        return readMono.map(data -> {
            if (data.length == 0) {
                return errorOutcome(STATUS_END_OF_FILE, SMB2_READ, respFlags, messageId, treeId, sessionId, session);
            }
            ByteBuffer body = ByteBuffer.allocate(16 + data.length).order(ByteOrder.LITTLE_ENDIAN);
            body.putShort((short) 17);
            body.put((byte) (64 + 16));
            body.put((byte) 0);
            body.putInt(data.length);
            body.putInt(0);
            body.putInt(0);
            body.put(data);
            return new PduOutcome(
                    STATUS_SUCCESS, SMB2_READ, respFlags, messageId, treeId, sessionId,
                    body.array(), session.signingKey16, false);
        });
    }

    private PduOutcome handleIoctl(
            ConnectionContext conn,
            CompoundChainState chain,
            byte[] pdu,
            int respFlags,
            long messageId,
            int treeId,
            long sessionId,
            boolean related) {
        SessionState session = conn.sessions.get(sessionId);
        if (session == null) {
            return errorOutcome(
                    STATUS_USER_SESSION_DELETED, SMB2_IOCTL, respFlags, messageId, treeId, sessionId, null);
        }
        if (pdu.length < 64 + 56) {
            return errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_IOCTL, respFlags, messageId, treeId, sessionId, session);
        }
        ByteBuffer bb = ByteBuffer.wrap(pdu).order(ByteOrder.LITTLE_ENDIAN);
        int ctlCode = bb.getInt(64 + 4);
        long fidP = bb.getLong(64 + 8);
        long fidV = bb.getLong(64 + 16);

        if (ctlCode == 0x00140204 /* FSCTL_VALIDATE_NEGOTIATE_INFO */) {
            ByteBuffer out = ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN);
            out.putInt(conn.serverCapabilities);
            out.put(serverGuid16);
            out.putShort((short) conn.serverSecurityMode);
            out.putShort((short) conn.negotiatedDialect);
            return buildIoctlOutcome(session, respFlags, messageId, treeId, sessionId, ctlCode, fidP, fidV, out.array());
        }
        if (ctlCode == 0x00140078 /* FSCTL_SRV_REQUEST_RESUME_KEY */) {
            OpenHandle h = resolveHandle(session, chain, bb, 64 + 8, related);
            if (h == null) {
                return errorOutcome(STATUS_FILE_CLOSED, SMB2_IOCTL, respFlags, messageId, treeId, sessionId, session);
            }
            ByteBuffer out = ByteBuffer.allocate(32).order(ByteOrder.LITTLE_ENDIAN);
            out.putLong(h.persistentId);
            out.putLong(h.volatileId);
            out.putLong(0x4D41475241544845L);
            out.putInt(0);
            out.putInt(0);
            return buildIoctlOutcome(
                    session, respFlags, messageId, treeId, sessionId, ctlCode, h.persistentId, h.volatileId, out.array());
        }
        if (ctlCode == 0x00060194 || ctlCode == 0x000601B0 /* FSCTL_DFS_GET_REFERRALS */) {
            return errorOutcome(STATUS_FS_DRIVER_REQUIRED, SMB2_IOCTL, respFlags, messageId, treeId, sessionId, session);
        }
        return errorOutcome(STATUS_NOT_SUPPORTED, SMB2_IOCTL, respFlags, messageId, treeId, sessionId, session);
    }

    private static PduOutcome buildIoctlOutcome(
            SessionState session,
            int respFlags,
            long messageId,
            int treeId,
            long sessionId,
            int ctlCode,
            long fidP,
            long fidV,
            byte[] outData) {
        ByteBuffer body = ByteBuffer.allocate(48 + Math.max(1, outData.length)).order(ByteOrder.LITTLE_ENDIAN);
        body.putShort((short) 49);
        body.putShort((short) 0);
        body.putInt(ctlCode);
        body.putLong(fidP);
        body.putLong(fidV);
        body.putInt(64 + 48);
        body.putInt(0);
        body.putInt(64 + 48);
        body.putInt(outData.length);
        body.putInt(0);
        body.putInt(0);
        if (outData.length > 0) {
            body.put(outData);
        }
        return new PduOutcome(
                STATUS_SUCCESS, SMB2_IOCTL, respFlags, messageId, treeId, sessionId,
                body.array(), session.signingKey16, false);
    }

    private Mono<PduOutcome> handleQueryDirectory(
            ConnectionContext conn,
            CompoundChainState chain,
            byte[] pdu,
            int respFlags,
            long messageId,
            int treeId,
            long sessionId,
            boolean related) {
        SessionState session = conn.sessions.get(sessionId);
        if (session == null || session.identity == null) {
            return Mono.just(errorOutcome(
                    STATUS_USER_SESSION_DELETED, SMB2_QUERY_DIRECTORY, respFlags, messageId, treeId, sessionId, null));
        }
        if (pdu.length < 64 + 32) {
            return Mono.just(errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_QUERY_DIRECTORY, respFlags, messageId, treeId, sessionId, session));
        }
        ByteBuffer bb = ByteBuffer.wrap(pdu).order(ByteOrder.LITTLE_ENDIAN);
        int infoClass = bb.get(64 + 2) & 0xff;
        int qFlags = bb.get(64 + 3) & 0xff;
        OpenHandle h = resolveHandle(session, chain, bb, 64 + 8, related);
        if (h == null) {
            return Mono.just(errorOutcome(
                    STATUS_FILE_CLOSED, SMB2_QUERY_DIRECTORY, respFlags, messageId, treeId, sessionId, session));
        }
        if (!h.directory) {
            return Mono.just(errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_QUERY_DIRECTORY, respFlags, messageId, treeId, sessionId, session));
        }
        int fnOff = bb.getShort(64 + 24) & 0xffff;
        int fnLen = bb.getShort(64 + 26) & 0xffff;
        int maxOut = bb.getInt(64 + 28);
        String pattern = (fnLen > 0 && fnOff >= 64 && fnOff + fnLen <= pdu.length)
                ? new String(pdu, fnOff, fnLen, StandardCharsets.UTF_16LE)
                : "*";

        boolean restart = (qFlags & 0x01) != 0 || (qFlags & 0x10) != 0
                || h.cachedDirListing == null
                || !pattern.equals(h.cachedDirPattern);
        boolean single = (qFlags & 0x02) != 0;

        Mono<List<DirEnumItem>> listingMono;
        if (restart) {
            listingMono = s3Bridge.listDirectChildren(session.identity, h.bucket, h.relativeKey)
                    .map(children -> {
                        Pattern glob = compileSmbGlob(pattern);
                        List<DirEnumItem> items = new ArrayList<>();
                        if (glob.matcher(".").matches()) {
                            items.add(new DirEnumItem(".", true, 0L, h.mtime, h.persistentId));
                        }
                        if (glob.matcher("..").matches()) {
                            items.add(new DirEnumItem("..", true, 0L, h.mtime,
                                    deterministicFileId64(h.bucket, "/")));
                        }
                        for (TimeMachineS3Bridge.ChildEntry c : children) {
                            if (glob.matcher(c.name()).matches()) {
                                String full = h.relativeKey.isEmpty() ? c.name() : h.relativeKey + "/" + c.name();
                                items.add(new DirEnumItem(
                                        c.name(), c.directory(), c.sizeBytes(), c.mtime(),
                                        deterministicFileId64(h.bucket, full)));
                            }
                        }
                        h.cachedDirListing = items;
                        h.cachedDirPattern = pattern;
                        h.dirCursorIndex = 0;
                        return items;
                    });
        } else {
            listingMono = Mono.just(h.cachedDirListing);
        }

        return listingMono.map(items -> {
            if (items.isEmpty() && restart && !pattern.contains("*") && !pattern.contains("?")) {
                return errorOutcome(
                        STATUS_NO_SUCH_FILE, SMB2_QUERY_DIRECTORY, respFlags, messageId, treeId, sessionId, session);
            }
            if (h.dirCursorIndex >= items.size()) {
                return errorOutcome(
                        STATUS_NO_MORE_FILES, SMB2_QUERY_DIRECTORY, respFlags, messageId, treeId, sessionId, session);
            }

            List<byte[]> encodedEntries = new ArrayList<>();
            int totalBytes = 0;
            while (h.dirCursorIndex < items.size()) {
                DirEnumItem item = items.get(h.dirCursorIndex);
                byte[] rec = encodeDirectoryEntry(infoClass, item);
                if (rec == null) {
                    return errorOutcome(
                            STATUS_NOT_SUPPORTED, SMB2_QUERY_DIRECTORY, respFlags, messageId, treeId, sessionId, session);
                }
                int aligned = (rec.length + 7) & ~7;
                if (!encodedEntries.isEmpty() && totalBytes + aligned > maxOut) {
                    break;
                }
                if (encodedEntries.isEmpty() && rec.length > maxOut) {
                    return errorOutcome(
                            STATUS_BUFFER_OVERFLOW, SMB2_QUERY_DIRECTORY, respFlags, messageId, treeId, sessionId, session);
                }
                encodedEntries.add(rec);
                totalBytes += aligned;
                h.dirCursorIndex++;
                if (single) {
                    break;
                }
            }

            ByteArrayOutputStream dirBuf = new ByteArrayOutputStream(totalBytes);
            for (int i = 0; i < encodedEntries.size(); i++) {
                byte[] entry = encodedEntries.get(i);
                boolean last = (i == encodedEntries.size() - 1);
                int padded = last ? entry.length : ((entry.length + 7) & ~7);
                byte[] block = new byte[padded];
                System.arraycopy(entry, 0, block, 0, entry.length);
                ByteBuffer.wrap(block, 0, 4).order(ByteOrder.LITTLE_ENDIAN).putInt(last ? 0 : padded);
                dirBuf.writeBytes(block);
            }
            byte[] outBytes = dirBuf.toByteArray();
            ByteBuffer body = ByteBuffer.allocate(8 + outBytes.length).order(ByteOrder.LITTLE_ENDIAN);
            body.putShort((short) 9);
            body.putShort((short) (64 + 8));
            body.putInt(outBytes.length);
            body.put(outBytes);
            return new PduOutcome(
                    STATUS_SUCCESS, SMB2_QUERY_DIRECTORY, respFlags, messageId, treeId, sessionId,
                    body.array(), session.signingKey16, false);
        });
    }

    private static byte[] encodeDirectoryEntry(int infoClass, DirEnumItem item) {
        byte[] nameBytes = item.name().getBytes(StandardCharsets.UTF_16LE);
        long ft = toFileTime(item.mtime());
        long eof = item.directory() ? 0L : item.sizeBytes();
        long alloc = item.directory() ? 0L : ((eof + 4095L) & ~4095L);
        int attrs = item.directory() ? FILE_ATTRIBUTE_DIRECTORY : FILE_ATTRIBUTE_ARCHIVE;

        return switch (infoClass) {
            case 0x01 /* FileDirectoryInformation */ -> {
                ByteBuffer b = ByteBuffer.allocate(64 + nameBytes.length).order(ByteOrder.LITTLE_ENDIAN);
                b.putInt(0);
                b.putInt(0);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(eof);
                b.putLong(alloc);
                b.putInt(attrs);
                b.putInt(nameBytes.length);
                b.put(nameBytes);
                yield b.array();
            }
            case 0x02 /* FileFullDirectoryInformation */ -> {
                ByteBuffer b = ByteBuffer.allocate(68 + nameBytes.length).order(ByteOrder.LITTLE_ENDIAN);
                b.putInt(0);
                b.putInt(0);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(eof);
                b.putLong(alloc);
                b.putInt(attrs);
                b.putInt(nameBytes.length);
                b.putInt(0); // EaSize
                b.put(nameBytes);
                yield b.array();
            }
            case 0x26 /* FileIdFullDirectoryInformation */ -> {
                ByteBuffer b = ByteBuffer.allocate(80 + nameBytes.length).order(ByteOrder.LITTLE_ENDIAN);
                b.putInt(0);
                b.putInt(0);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(eof);
                b.putLong(alloc);
                b.putInt(attrs);
                b.putInt(nameBytes.length);
                b.putInt(0); // EaSize
                b.putInt(0); // Reserved
                b.putLong(item.fileId());
                b.put(nameBytes);
                yield b.array();
            }
            case 0x03 /* FileBothDirectoryInformation */ -> {
                ByteBuffer b = ByteBuffer.allocate(94 + nameBytes.length).order(ByteOrder.LITTLE_ENDIAN);
                b.putInt(0);
                b.putInt(0);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(eof);
                b.putLong(alloc);
                b.putInt(attrs);
                b.putInt(nameBytes.length);
                b.putInt(0); // EaSize
                b.put((byte) 0); // ShortNameLength
                b.put((byte) 0); // Reserved1
                b.position(94);
                b.put(nameBytes);
                yield b.array();
            }
            case 0x25 /* FileIdBothDirectoryInformation */ -> {
                ByteBuffer b = ByteBuffer.allocate(104 + nameBytes.length).order(ByteOrder.LITTLE_ENDIAN);
                b.putInt(0);
                b.putInt(0);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(eof);
                b.putLong(alloc);
                b.putInt(attrs);
                b.putInt(nameBytes.length);
                b.putInt(0); // EaSize
                b.put((byte) 0); // ShortNameLength
                b.put((byte) 0); // Reserved1
                b.position(94);
                b.putShort((short) 0); // Reserved2
                b.putLong(item.fileId());
                b.put(nameBytes);
                yield b.array();
            }
            case 0x0C /* FileNamesInformation */ -> {
                ByteBuffer b = ByteBuffer.allocate(12 + nameBytes.length).order(ByteOrder.LITTLE_ENDIAN);
                b.putInt(0);
                b.putInt(0);
                b.putInt(nameBytes.length);
                b.put(nameBytes);
                yield b.array();
            }
            default -> null;
        };
    }

    private Mono<PduOutcome> handleQueryInfo(
            ConnectionContext conn,
            CompoundChainState chain,
            byte[] pdu,
            int respFlags,
            long messageId,
            int treeId,
            long sessionId,
            boolean related) {
        SessionState session = conn.sessions.get(sessionId);
        if (session == null || session.identity == null) {
            return Mono.just(errorOutcome(
                    STATUS_USER_SESSION_DELETED, SMB2_QUERY_INFO, respFlags, messageId, treeId, sessionId, null));
        }
        if (pdu.length < 64 + 40) {
            return Mono.just(errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_QUERY_INFO, respFlags, messageId, treeId, sessionId, session));
        }
        ByteBuffer bb = ByteBuffer.wrap(pdu).order(ByteOrder.LITTLE_ENDIAN);
        int infoType = bb.get(64 + 2) & 0xff;
        int infoClass = bb.get(64 + 3) & 0xff;
        int maxOut = bb.getInt(64 + 4);
        OpenHandle h = resolveHandle(session, chain, bb, 64 + 24, related);
        if (h == null) {
            return Mono.just(errorOutcome(
                    STATUS_FILE_CLOSED, SMB2_QUERY_INFO, respFlags, messageId, treeId, sessionId, session));
        }

        if (infoType == 0x01 /* SMB2_0_INFO_FILE */) {
            byte[] info = encodeFileInfo(infoClass, h);
            if (info == null) {
                return Mono.just(errorOutcome(
                        STATUS_NOT_SUPPORTED, SMB2_QUERY_INFO, respFlags, messageId, treeId, sessionId, session));
            }
            return Mono.just(wrapQueryInfoResponse(session, respFlags, messageId, treeId, sessionId, info, maxOut));
        }
        if (infoType == 0x02 /* SMB2_0_INFO_FILESYSTEM */) {
            return s3Bridge.computeBucketUsedBytes(h.bucket)
                    .map(usedBytes -> {
                        byte[] fsInfo = encodeFilesystemInfo(infoClass, h.bucket, usedBytes);
                        if (fsInfo == null) {
                            return errorOutcome(
                                    STATUS_NOT_SUPPORTED, SMB2_QUERY_INFO, respFlags,
                                    messageId, treeId, sessionId, session);
                        }
                        return wrapQueryInfoResponse(session, respFlags, messageId, treeId, sessionId, fsInfo, maxOut);
                    });
        }
        if (infoType == 0x03 /* SMB2_0_INFO_SECURITY */) {
            // Minimal self-relative SECURITY_DESCRIPTOR (Revision=1, Control=0x8004 SE_SELF_RELATIVE|SE_DACL_PRESENT)
            byte[] sd = new byte[20];
            sd[0] = 1;
            sd[2] = 0x04;
            sd[3] = (byte) 0x80;
            return Mono.just(wrapQueryInfoResponse(session, respFlags, messageId, treeId, sessionId, sd, maxOut));
        }
        return Mono.just(errorOutcome(
                STATUS_NOT_SUPPORTED, SMB2_QUERY_INFO, respFlags, messageId, treeId, sessionId, session));
    }

    private PduOutcome wrapQueryInfoResponse(
            SessionState session, int respFlags, long messageId, int treeId, long sessionId, byte[] info, int maxOut) {
        int status = STATUS_SUCCESS;
        byte[] payload = info;
        if (info.length > maxOut) {
            if (maxOut <= 0) {
                return errorOutcome(
                        STATUS_BUFFER_OVERFLOW, SMB2_QUERY_INFO, respFlags, messageId, treeId, sessionId, session);
            }
            payload = Arrays.copyOf(info, maxOut);
            status = STATUS_BUFFER_OVERFLOW;
        }
        ByteBuffer body = ByteBuffer.allocate(8 + payload.length).order(ByteOrder.LITTLE_ENDIAN);
        body.putShort((short) 9);
        body.putShort((short) (64 + 8));
        body.putInt(payload.length);
        body.put(payload);
        return new PduOutcome(
                status, SMB2_QUERY_INFO, respFlags, messageId, treeId, sessionId,
                body.array(), session.signingKey16, false);
    }

    private static byte[] encodeFileInfo(int infoClass, OpenHandle h) {
        long ft = toFileTime(h.mtime);
        long eof = h.directory ? 0L : h.logicalSize;
        long alloc = h.directory ? 0L : ((eof + 4095L) & ~4095L);
        int attrs = h.directory ? FILE_ATTRIBUTE_DIRECTORY : FILE_ATTRIBUTE_ARCHIVE;

        return switch (infoClass) {
            case 4 /* FileBasicInformation */ -> {
                ByteBuffer b = ByteBuffer.allocate(40).order(ByteOrder.LITTLE_ENDIAN);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putInt(attrs);
                b.putInt(0);
                yield b.array();
            }
            case 5 /* FileStandardInformation */ -> {
                ByteBuffer b = ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN);
                b.putLong(alloc);
                b.putLong(eof);
                b.putInt(1); // NumberOfLinks
                b.put((byte) (h.deleteOnClose ? 1 : 0));
                b.put((byte) (h.directory ? 1 : 0));
                b.putShort((short) 0);
                yield b.array();
            }
            case 6 /* FileInternalInformation */ ->
                    ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(h.persistentId).array();
            case 7 /* FileEaInformation */ -> new byte[4];
            case 8 /* FileAccessInformation */ ->
                    ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(0x001F01FF).array();
            case 14 /* FilePositionInformation */ -> new byte[8];
            case 16 /* FileModeInformation */ -> new byte[4];
            case 17 /* FileAlignmentInformation */ -> new byte[4];
            case 18 /* FileAllInformation */ -> {
                byte[] nameBytes = ("\\" + h.relativeKey.replace('/', '\\')).getBytes(StandardCharsets.UTF_16LE);
                ByteBuffer b = ByteBuffer.allocate(100 + nameBytes.length).order(ByteOrder.LITTLE_ENDIAN);
                // Basic (40)
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putInt(attrs);
                b.putInt(0);
                // Standard (24)
                b.putLong(alloc);
                b.putLong(eof);
                b.putInt(1);
                b.put((byte) (h.deleteOnClose ? 1 : 0));
                b.put((byte) (h.directory ? 1 : 0));
                b.putShort((short) 0);
                // Internal (8)
                b.putLong(h.persistentId);
                // Ea (4)
                b.putInt(0);
                // Access (4)
                b.putInt(0x001F01FF);
                // Position (8)
                b.putLong(0L);
                // Mode (4)
                b.putInt(0);
                // Alignment (4)
                b.putInt(0);
                // NameInformation (4 + name)
                b.putInt(nameBytes.length);
                b.put(nameBytes);
                yield b.array();
            }
            case 22 /* FileStreamInformation */ -> {
                if (h.directory) {
                    yield new byte[0];
                }
                byte[] sName = "::$DATA".getBytes(StandardCharsets.UTF_16LE);
                ByteBuffer b = ByteBuffer.allocate(24 + sName.length).order(ByteOrder.LITTLE_ENDIAN);
                b.putInt(0);
                b.putInt(sName.length);
                b.putLong(eof);
                b.putLong(alloc);
                b.put(sName);
                yield b.array();
            }
            case 34 /* FileNetworkOpenInformation */ -> {
                ByteBuffer b = ByteBuffer.allocate(56).order(ByteOrder.LITTLE_ENDIAN);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(ft);
                b.putLong(alloc);
                b.putLong(eof);
                b.putInt(attrs);
                b.putInt(0);
                yield b.array();
            }
            case 35 /* FileAttributeTagInformation */ -> {
                ByteBuffer b = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
                b.putInt(attrs);
                b.putInt(0);
                yield b.array();
            }
            default -> null;
        };
    }

    private byte[] encodeFilesystemInfo(int infoClass, String bucket, long usedBytes) {
        long quota = Math.max(64L * 1024 * 1024, properties.getQuotaBytes());
        long blockSize = 4096L;
        long totalUnits = quota / blockSize;
        long usedUnits = Math.min(totalUnits, (usedBytes + blockSize - 1) / blockSize);
        long availUnits = Math.max(0L, totalUnits - usedUnits);

        return switch (infoClass) {
            case 1 /* FileFsVolumeInformation */ -> {
                byte[] label = bucket.getBytes(StandardCharsets.UTF_16LE);
                ByteBuffer b = ByteBuffer.allocate(18 + label.length).order(ByteOrder.LITTLE_ENDIAN);
                b.putLong(serverStartFileTime);
                b.putInt((int) deterministicFileId64(bucket, "vol"));
                b.putInt(label.length);
                b.put((byte) 0);
                b.put((byte) 0);
                b.put(label);
                yield b.array();
            }
            case 3 /* FileFsSizeInformation */ -> {
                ByteBuffer b = ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN);
                b.putLong(totalUnits);
                b.putLong(availUnits);
                b.putInt(1); // SectorsPerAllocationUnit
                b.putInt((int) blockSize);
                yield b.array();
            }
            case 4 /* FileFsDeviceInformation */ -> {
                ByteBuffer b = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
                b.putInt(0x00000007); // FILE_DEVICE_DISK
                b.putInt(0x00000020); // FILE_REMOTE_DEVICE
                yield b.array();
            }
            case 5 /* FileFsAttributeInformation */ -> {
                byte[] fsName = "MagratheaS3".getBytes(StandardCharsets.UTF_16LE);
                ByteBuffer b = ByteBuffer.allocate(12 + fsName.length).order(ByteOrder.LITTLE_ENDIAN);
                // FILE_CASE_SENSITIVE_SEARCH | FILE_CASE_PRESERVED_NAMES | FILE_UNICODE_ON_DISK | FILE_NAMED_STREAMS
                b.putInt(0x00000001 | 0x00000002 | 0x00000004 | 0x00040000);
                b.putInt(1024);
                b.putInt(fsName.length);
                b.put(fsName);
                yield b.array();
            }
            case 7 /* FileFsFullSizeInformation */ -> {
                ByteBuffer b = ByteBuffer.allocate(32).order(ByteOrder.LITTLE_ENDIAN);
                b.putLong(totalUnits);
                b.putLong(availUnits);
                b.putLong(availUnits);
                b.putInt(1);
                b.putInt((int) blockSize);
                yield b.array();
            }
            default -> null;
        };
    }

    private Mono<PduOutcome> handleSetInfo(
            ConnectionContext conn,
            CompoundChainState chain,
            byte[] pdu,
            int respFlags,
            long messageId,
            int treeId,
            long sessionId,
            boolean related) {
        SessionState session = conn.sessions.get(sessionId);
        if (session == null || session.identity == null) {
            return Mono.just(errorOutcome(
                    STATUS_USER_SESSION_DELETED, SMB2_SET_INFO, respFlags, messageId, treeId, sessionId, null));
        }
        if (pdu.length < 64 + 32) {
            return Mono.just(errorOutcome(
                    STATUS_INVALID_PARAMETER, SMB2_SET_INFO, respFlags, messageId, treeId, sessionId, session));
        }
        ByteBuffer bb = ByteBuffer.wrap(pdu).order(ByteOrder.LITTLE_ENDIAN);
        int infoType = bb.get(64 + 2) & 0xff;
        int infoClass = bb.get(64 + 3) & 0xff;
        int bufLen = bb.getInt(64 + 4);
        int bufOff = bb.getShort(64 + 8) & 0xffff;
        OpenHandle h = resolveHandle(session, chain, bb, 64 + 16, related);
        if (h == null) {
            return Mono.just(errorOutcome(
                    STATUS_FILE_CLOSED, SMB2_SET_INFO, respFlags, messageId, treeId, sessionId, session));
        }
        if (infoType != 0x01 || bufOff < 64 || bufOff + bufLen > pdu.length) {
            return Mono.just(setInfoSuccessOutcome(session, respFlags, messageId, treeId, sessionId));
        }

        ByteBuffer infoBuf = ByteBuffer.wrap(pdu, bufOff, bufLen).slice().order(ByteOrder.LITTLE_ENDIAN);
        return switch (infoClass) {
            case 4 /* FileBasicInformation */ ->
                    Mono.just(setInfoSuccessOutcome(session, respFlags, messageId, treeId, sessionId));
            case 13 /* FileDispositionInformation */ -> {
                if (bufLen >= 1) {
                    h.deleteOnClose = (infoBuf.get(0) != 0);
                }
                yield Mono.just(setInfoSuccessOutcome(session, respFlags, messageId, treeId, sessionId));
            }
            case 19 /* FileAllocationInformation */, 20 /* FileEndOfFileInformation */ -> {
                if (bufLen < 8 || h.directory) {
                    yield Mono.just(setInfoSuccessOutcome(session, respFlags, messageId, treeId, sessionId));
                }
                long newSize = Math.max(0L, infoBuf.getLong(0));
                if (infoClass == 19 && newSize <= h.logicalSize) {
                    yield Mono.just(setInfoSuccessOutcome(session, respFlags, messageId, treeId, sessionId));
                }
                yield ensureStagingFileMaterialized(h)
                        .flatMap(path -> Mono.fromCallable(() -> {
                            try (FileChannel ch = FileChannel.open(path, StandardOpenOption.WRITE)) {
                                if (newSize < ch.size()) {
                                    ch.truncate(newSize);
                                }
                            }
                            h.logicalSize = newSize;
                            h.dirty.set(true);
                            return setInfoSuccessOutcome(session, respFlags, messageId, treeId, sessionId);
                        }).subscribeOn(TimeMachineS3Bridge.STAGE_SCHEDULER));
            }
            case 10 /* FileRenameInformation */ -> {
                if (bufLen < 20) {
                    yield Mono.just(errorOutcome(
                            STATUS_INVALID_PARAMETER, SMB2_SET_INFO, respFlags, messageId, treeId, sessionId, session));
                }
                boolean replaceIfExists = infoBuf.get(0) != 0;
                int nameLen = infoBuf.getInt(16);
                if (nameLen <= 0 || 20 + nameLen > bufLen) {
                    yield Mono.just(errorOutcome(
                            STATUS_INVALID_PARAMETER, SMB2_SET_INFO, respFlags, messageId, treeId, sessionId, session));
                }
                String targetRaw = new String(pdu, bufOff + 20, nameLen, StandardCharsets.UTF_16LE);
                final String targetClean;
                try {
                    targetClean = TimeMachineS3Bridge.stripSlashes(targetRaw);
                } catch (IllegalArgumentException badPath) {
                    yield Mono.just(errorOutcome(
                            STATUS_OBJECT_NAME_INVALID, SMB2_SET_INFO, respFlags, messageId, treeId, sessionId, session));
                }
                yield flushDirtyHandleToS3(session, h)
                        .then(s3Bridge.rename(session.identity, h.bucket, h.relativeKey, targetClean, replaceIfExists))
                        .doOnSuccess(v -> h.relativeKey = targetClean)
                        .thenReturn(setInfoSuccessOutcome(session, respFlags, messageId, treeId, sessionId));
            }
            default -> Mono.just(setInfoSuccessOutcome(session, respFlags, messageId, treeId, sessionId));
        };
    }

    private static PduOutcome setInfoSuccessOutcome(
            SessionState session, int respFlags, long messageId, int treeId, long sessionId) {
        byte[] body = new byte[]{0x02, 0x00}; // StructureSize = 2 ([MS-SMB2] 2.2.40)
        return new PduOutcome(
                STATUS_SUCCESS, SMB2_SET_INFO, respFlags, messageId, treeId, sessionId,
                body, session.signingKey16, false);
    }

    // ── Apple AAPL Create Context & Helpers ──

    private record CreateContextItem(String name, byte[] data) {}

    private static List<CreateContextItem> parseCreateContexts(byte[] pdu, int ctxOff, int ctxLen) {
        List<CreateContextItem> list = new ArrayList<>(3);
        int pos = ctxOff;
        int limit = ctxOff + ctxLen;
        while (pos + 16 <= limit) {
            ByteBuffer bb = ByteBuffer.wrap(pdu, pos, limit - pos).slice().order(ByteOrder.LITTLE_ENDIAN);
            int next = bb.getInt(0);
            int nOff = bb.getShort(4) & 0xffff;
            int nLen = bb.getShort(6) & 0xffff;
            int dOff = bb.getShort(10) & 0xffff;
            int dLen = bb.getInt(12);
            if (pos + nOff + nLen <= limit && pos + dOff + dLen <= limit && nLen > 0) {
                String tag = new String(pdu, pos + nOff, nLen, StandardCharsets.US_ASCII);
                byte[] data = dLen > 0 ? Arrays.copyOfRange(pdu, pos + dOff, pos + dOff + dLen) : new byte[0];
                list.add(new CreateContextItem(tag, data));
            }
            if (next <= 0) {
                break;
            }
            pos += next;
        }
        return list;
    }

    private static byte[] encodeCreateContexts(List<CreateContextItem> items) {
        if (items.isEmpty()) {
            return new byte[0];
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream(items.size() * 64);
        for (int i = 0; i < items.size(); i++) {
            CreateContextItem it = items.get(i);
            boolean last = (i == items.size() - 1);
            byte[] name = it.name().getBytes(StandardCharsets.US_ASCII);
            int nameOff = 16;
            int dataOff = (nameOff + name.length + 7) & ~7;
            int rawLen = dataOff + it.data().length;
            int paddedLen = last ? rawLen : ((rawLen + 7) & ~7);
            byte[] block = new byte[paddedLen];
            ByteBuffer bb = ByteBuffer.wrap(block).order(ByteOrder.LITTLE_ENDIAN);
            bb.putInt(last ? 0 : paddedLen);
            bb.putShort((short) nameOff);
            bb.putShort((short) name.length);
            bb.putShort((short) 0);
            bb.putShort((short) (it.data().length > 0 ? dataOff : 0));
            bb.putInt(it.data().length);
            System.arraycopy(name, 0, block, nameOff, name.length);
            if (it.data().length > 0) {
                System.arraycopy(it.data(), 0, block, dataOff, it.data().length);
            }
            out.writeBytes(block);
        }
        return out.toByteArray();
    }

    private byte[] buildAaplResponseContext(ConnectionContext conn, byte[] reqData) {
        if (reqData.length < 16) {
            return null;
        }
        ByteBuffer req = ByteBuffer.wrap(reqData).order(ByteOrder.LITTLE_ENDIAN);
        int cmd = req.getInt(0);
        if (cmd != AAPL_SERVER_QUERY) {
            return null;
        }
        long reqBitmap = req.getLong(8);
        conn.aaplNegotiated = true;

        long replyBitmap = reqBitmap & (AAPL_BIT_SERVER_CAPS | AAPL_BIT_VOLUME_CAPS | AAPL_BIT_MODEL_INFO);
        byte[] modelUtf16 = properties.getModelCode().getBytes(StandardCharsets.UTF_16LE);
        ByteArrayOutputStream resp = new ByteArrayOutputStream(64);
        ByteBuffer hdr = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN);
        hdr.putInt(AAPL_SERVER_QUERY);
        hdr.putInt(0);
        hdr.putLong(replyBitmap);
        resp.writeBytes(hdr.array());

        if ((replyBitmap & AAPL_BIT_SERVER_CAPS) != 0) {
            long serverCaps = AAPL_SUPPORTS_READ_DIR_ATTR
                    | AAPL_SUPPORTS_OSX_COPYFILE
                    | AAPL_UNIX_BASED;
            resp.writeBytes(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(serverCaps).array());
        }
        if ((replyBitmap & AAPL_BIT_VOLUME_CAPS) != 0) {
            long volCaps = AAPL_VOLUME_SUPPORT_RESOLVE_ID
                    | AAPL_VOLUME_CASE_SENSITIVE
                    | AAPL_SUPPORTS_FULL_SYNC;
            resp.writeBytes(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(volCaps).array());
        }
        if ((replyBitmap & AAPL_BIT_MODEL_INFO) != 0) {
            ByteBuffer mb = ByteBuffer.allocate(8 + modelUtf16.length).order(ByteOrder.LITTLE_ENDIAN);
            mb.putInt(0);
            mb.putInt(modelUtf16.length);
            mb.put(modelUtf16);
            resp.writeBytes(mb.array());
        }
        return resp.toByteArray();
    }

    private OpenHandle resolveHandle(
            SessionState session, CompoundChainState chain, ByteBuffer bb, int fileIdOffset, boolean related) {
        long fidP = bb.getLong(fileIdOffset);
        long fidV = bb.getLong(fileIdOffset + 8);
        if (related && fidP == -1L && fidV == -1L) {
            fidV = chain.lastVolatileFileId;
        }
        return session.handles.get(fidV);
    }

    private static PduOutcome simple4ByteOutcome(
            SessionState session, int command, int respFlags, long messageId, int treeId, long sessionId) {
        byte[] body = new byte[]{0x04, 0x00, 0x00, 0x00};
        byte[] key = session != null ? session.signingKey16 : null;
        return new PduOutcome(STATUS_SUCCESS, command, respFlags, messageId, treeId, sessionId, body, key, false);
    }

    private static PduOutcome errorOutcome(
            int ntStatus,
            int command,
            int respFlags,
            long messageId,
            int treeId,
            long sessionId,
            SessionState session) {
        byte[] body = new byte[9];
        body[0] = 0x09;
        body[1] = 0x00;
        byte[] key = session != null ? session.signingKey16 : null;
        return new PduOutcome(ntStatus, command, respFlags, messageId, treeId, sessionId, body, key, false);
    }

    private static int mapThrowableToNtStatus(Throwable err) {
        if (err instanceof TimeMachineS3Bridge.AccessDeniedException) {
            return STATUS_ACCESS_DENIED;
        }
        if (err instanceof TimeMachineS3Bridge.ObjectLockedException) {
            return STATUS_SHARING_VIOLATION;
        }
        if (err instanceof ObjectWritePreconditionFailedException) {
            return STATUS_OBJECT_NAME_COLLISION;
        }
        if (err instanceof IllegalArgumentException) {
            return STATUS_OBJECT_NAME_INVALID;
        }
        return STATUS_INVALID_PARAMETER;
    }

    private static String extractShareFromUnc(String unc) {
        String norm = unc.replace('/', '\\');
        while (norm.startsWith("\\")) {
            norm = norm.substring(1);
        }
        int slash = norm.indexOf('\\');
        if (slash < 0 || slash + 1 >= norm.length()) {
            return "";
        }
        String rest = norm.substring(slash + 1);
        int next = rest.indexOf('\\');
        return next >= 0 ? rest.substring(0, next) : rest;
    }

    private static Pattern compileSmbGlob(String pattern) {
        if (pattern == null || pattern.isEmpty() || "*".equals(pattern) || "*.*".equals(pattern)) {
            return Pattern.compile(".*");
        }
        StringBuilder sb = new StringBuilder("^");
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '*' || c == '<') {
                sb.append(".*");
            } else if (c == '?' || c == '>') {
                sb.append('.');
            } else if (c == '"') {
                sb.append("\\.");
            } else if ("\\.[]{}()+-^$|".indexOf(c) >= 0) {
                sb.append('\\').append(c);
            } else {
                sb.append(c);
            }
        }
        sb.append('$');
        return Pattern.compile(sb.toString(), Pattern.CASE_INSENSITIVE);
    }

    private static long deterministicFileId64(String bucket, String key) {
        try {
            byte[] h = MessageDigest.getInstance("SHA-256")
                    .digest((bucket + ":" + key).getBytes(StandardCharsets.UTF_8));
            return ByteBuffer.wrap(h, 0, 8).order(ByteOrder.LITTLE_ENDIAN).getLong() & 0x7fffffffffffffffL;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] computeOnDiskFileId32(String bucket, String key) {
        try {
            return MessageDigest.getInstance("SHA-256")
                    .digest(("qfid:" + bucket + ":" + key).getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static long toFileTime(Instant instant) {
        long millis = (instant == null ? Instant.EPOCH : instant).toEpochMilli();
        return (millis + WINDOWS_EPOCH_DIFF_MILLIS) * 10_000L;
    }
}
