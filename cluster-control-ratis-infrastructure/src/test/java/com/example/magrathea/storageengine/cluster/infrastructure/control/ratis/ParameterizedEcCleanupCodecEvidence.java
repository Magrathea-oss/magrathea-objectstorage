package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import com.example.magrathea.storageengine.cluster.application.*;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.FileInfo;
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo;
import org.apache.ratis.util.MD5FileUtil;

import java.io.*;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;

/** Package-local codec/snapshot acceptance evidence for REQ-CLUSTER-039. */
public final class ParameterizedEcCleanupCodecEvidence {
    private ParameterizedEcCleanupCodecEvidence() { }

    public static boolean historicalVersion1BytesRemainExact(EcCleanupJob fixed) {
        try {
            EcArtifactRetirementId id = fixed.jobId();
            NodeIdentity owner = fixed.target();
            Instant at = Instant.parse("2026-07-16T12:06:00Z");
            String session = "historical-session";
            String token = EcCleanupCommands.canonicalDeletionToken(id, 1);
            List<EcCleanupCommands.Command> commands = List.of(
                    new EcCleanupCommands.Claim("historical-42", id, owner, session,
                            at, at.plusSeconds(30)),
                    new EcCleanupCommands.AuthorizeDeletion("historical-43", id, 1,
                            owner, session, at.plusSeconds(1), token),
                    new EcCleanupCommands.Complete("historical-44", id, token,
                            at.plusSeconds(2), "complete"),
                    new EcCleanupCommands.Block("historical-45", id, 1, owner,
                            session, at.plusSeconds(2), "blocked"));
            for (EcCleanupCommands.Command command : commands) {
                if (!Arrays.equals(ControlPlaneCodec.cleanup(command),
                        historicalCommand(command))) return false;
            }
            EcCleanupJobQuery query = new EcCleanupJobQuery(owner,
                    Set.of(EcCleanupState.READY, EcCleanupState.CLAIMED,
                            EcCleanupState.DELETION_AUTHORIZED), at, 16);
            return Arrays.equals(ControlPlaneCodec.queryCleanup(id),
                            write(out -> { out.writeByte(51); out.writeInt(1);
                                out.writeUTF(id.value()); }))
                    && Arrays.equals(ControlPlaneCodec.queryCleanups(query),
                            historicalQuery(query))
                    && new LocalArtifactPort.CleanupDeletionToken(id, 1, token)
                            .representationVersion() == 1
                    && ControlPlaneCodec.decodeCleanupJob(ControlPlaneCodec.encode(fixed))
                            .equals(fixed);
        } catch (RuntimeException failure) {
            return false;
        }
    }

    public static boolean type41Version2Unchanged(
            EcArtifactRetirement retirement, Instant at) {
        EcCleanupCommands.Retire command = new EcCleanupCommands.Retire(
                "req039-type41-compatibility", retirement, at);
        return ParameterizedEcRetirementCodecEvidence.commandType(command) == 41
                && ParameterizedEcRetirementCodecEvidence.commandVersion(command) == 2
                && ParameterizedEcRetirementCodecEvidence.roundTrips(command);
    }

    public static boolean roundTripsV2(
            EcCleanupCommands.Claim claim,
            EcCleanupCommands.AuthorizeDeletion authorize,
            EcCleanupCommands.Complete complete,
            EcCleanupCommands.Block block,
            NodeIdentity target,
            EcArtifactRetirementId jobId) {
        for (EcCleanupCommands.Command command : List.of(claim, authorize, complete, block)) {
            ControlPlaneCodec.Command decoded = ControlPlaneCodec.readCommand(
                    ControlPlaneCodec.cleanup(command));
            if (!(decoded instanceof ControlPlaneCodec.CleanupWrite write)
                    || !write.command().equals(command)
                    || command.representationVersion() != 2) return false;
        }
        ControlPlaneCodec.Command one = ControlPlaneCodec.readCommand(
                ControlPlaneCodec.queryCleanup(jobId, 2));
        EcCleanupJobQuery query = EcCleanupJobQuery.parameterized(target,
                Set.of(EcCleanupState.READY, EcCleanupState.CLAIMED,
                        EcCleanupState.DELETION_AUTHORIZED),
                Instant.parse("2026-07-16T12:06:00Z"), 16);
        ControlPlaneCodec.Command many = ControlPlaneCodec.readCommand(
                ControlPlaneCodec.queryCleanups(query));
        return one instanceof ControlPlaneCodec.QueryCleanup lookup
                && lookup.representationVersion() == 2
                && lookup.jobId().equals(jobId)
                && many instanceof ControlPlaneCodec.QueryCleanups list
                && list.query().equals(query);
    }

    public static boolean rejectsMalformedQueries(NodeIdentity target) {
        byte[] unknown = write(out -> {
            out.writeByte(52); out.writeInt(3); out.writeUTF(target.toString());
            out.writeInt(0); writeInstant(out, Instant.EPOCH); out.writeInt(16);
        });
        byte[] trailing = Arrays.copyOf(unknown, unknown.length + 1);
        byte[] zero = write(out -> {
            out.writeByte(52); out.writeInt(2); out.writeUTF(target.toString());
            out.writeInt(0); writeInstant(out, Instant.EPOCH); out.writeInt(0);
        });
        byte[] terminal = write(out -> {
            out.writeByte(52); out.writeInt(2); out.writeUTF(target.toString());
            out.writeInt(1); out.writeUTF(EcCleanupState.BLOCKED.name());
            writeInstant(out, Instant.EPOCH); out.writeInt(16);
        });
        return rejects(unknown) && rejects(trailing) && rejects(zero) && rejects(terminal);
    }

    public static boolean rejectsMalformedVersion2(
            EcArtifactRetirement retirement, NodeIdentity target) {
        EcArtifactRetirementId id = retirement.retirementId();
        Instant at = Instant.parse("2026-07-16T12:06:00Z");
        EcCleanupCommands.Claim claim = EcCleanupCommands.Claim.parameterized(
                "malformed-claim", id, target, "session", at, at.plusSeconds(30));
        byte[] unknown = ControlPlaneCodec.cleanup(claim);
        java.nio.ByteBuffer.wrap(unknown, 1, Integer.BYTES).putInt(3);
        byte[] original = ControlPlaneCodec.cleanup(claim);
        byte[] trailing = Arrays.copyOf(original, original.length + 1);
        boolean mismatch;
        try {
            new EcCleanupCommands.AuthorizeDeletion("mismatch", id, 1, target,
                    "session", at, id.value() + "-delete-1", 2);
            mismatch = false;
        } catch (IllegalArgumentException expected) { mismatch = true; }
        return rejects(unknown) && rejects(trailing) && mismatch
                && rejectsMalformedQueries(target);
    }

    /** Exact persisted lifecycle evidence from one real voter's latest snapshot. */
    public record LifecycleSnapshotEvidence(
            int schema,
            long index,
            boolean exactJob,
            Set<String> exactReplayCommandIds,
            String failure) {
        public boolean matches(Set<String> expectedCommandIds) {
            return schema == 6 && exactJob
                    && exactReplayCommandIds.equals(Set.copyOf(expectedCommandIds))
                    && failure.isEmpty();
        }
    }

    public static LifecycleSnapshotEvidence inspectLatestLifecycleSnapshot(
            Path ratisRoot,
            ObjectReferenceGeneration current,
            EcCleanupJob expectedJob,
            Map<String, EcCleanupJob> expectedLifecycleResults) {
        Path snapshot = null;
        int schema = -1;
        long index = -1;
        try {
            snapshot = latestSnapshot(ratisRoot);
            String name = snapshot.getFileName().toString();
            int separator = name.lastIndexOf('_');
            int termSeparator = name.lastIndexOf('.', separator);
            long term = Long.parseLong(name.substring(termSeparator + 1, separator));
            index = Long.parseLong(name.substring(separator + 1));
            try (DataInputStream in = new DataInputStream(Files.newInputStream(snapshot))) {
                schema = in.readInt();
            }
            if (schema != 6) {
                return new LifecycleSnapshotEvidence(schema, index, false, Set.of(),
                        "latest snapshot schema is " + schema + " rather than 6");
            }

            SingleFileSnapshotInfo info = new SingleFileSnapshotInfo(
                    new FileInfo(snapshot,
                            MD5FileUtil.readStoredMd5ForFile(snapshot.toFile())),
                    TermIndex.valueOf(term, index));
            ClusterControlStateMachine machine = new ClusterControlStateMachine(
                    membership(current));
            Method load = ClusterControlStateMachine.class.getDeclaredMethod(
                    "loadSnapshot", SingleFileSnapshotInfo.class);
            load.setAccessible(true);
            load.invoke(machine, info);

            String response = machine.query(org.apache.ratis.protocol.Message.valueOf(
                            org.apache.ratis.thirdparty.com.google.protobuf.ByteString.copyFrom(
                                    ControlPlaneCodec.queryCleanup(expectedJob.jobId(), 2))))
                    .join().getContent().toStringUtf8();
            String prefix = "OK\tC\t";
            boolean exactJob = response.startsWith(prefix)
                    && ControlPlaneCodec.decodeCleanupJob(
                            response.substring(prefix.length())).equals(expectedJob);

            java.lang.reflect.Field lifecycleField =
                    ClusterControlStateMachine.class.getDeclaredField(
                            "parameterizedCleanupLifecycleResults");
            lifecycleField.setAccessible(true);
            Map<?, ?> lifecycleResults = (Map<?, ?>) lifecycleField.get(machine);
            Set<String> exactReplayIds = new TreeSet<>();
            for (Map.Entry<String, EcCleanupJob> expected
                    : expectedLifecycleResults.entrySet()) {
                Object replay = lifecycleResults.get(expected.getKey());
                if (replay == null) continue;
                Method commandAccessor = replay.getClass().getDeclaredMethod("command");
                Method resultAccessor = replay.getClass().getDeclaredMethod("result");
                commandAccessor.setAccessible(true);
                resultAccessor.setAccessible(true);
                EcCleanupCommands.Command command =
                        (EcCleanupCommands.Command) commandAccessor.invoke(replay);
                EcCleanupJob result = (EcCleanupJob) resultAccessor.invoke(replay);
                if (command.commandId().equals(expected.getKey())
                        && command.jobId().equals(expectedJob.jobId())
                        && command.representationVersion() == 2
                        && result.equals(expected.getValue())) {
                    exactReplayIds.add(expected.getKey());
                }
            }
            return new LifecycleSnapshotEvidence(schema, index, exactJob,
                    Set.copyOf(exactReplayIds), "");
        } catch (Exception failure) {
            Throwable cause = failure instanceof java.lang.reflect.InvocationTargetException
                    && failure.getCause() != null ? failure.getCause() : failure;
            return new LifecycleSnapshotEvidence(schema, index, false, Set.of(),
                    "cannot inspect " + snapshot + ": " + cause);
        }
    }

    public static boolean rejectsInvalidSchema6(
            ObjectReferenceGeneration current, EcCleanupJob job) {
        try {
            MembershipSnapshot membership = membership(current);
            Path root = Path.of("target/reqcluster039/invalid-snapshots");
            Files.createDirectories(root);
            Path schema7 = root.resolve("snapshot-schema-7");
            writeEmptySnapshot(schema7, membership, 7);
            Path trailing = root.resolve("snapshot-schema-6-trailing");
            try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(trailing))) {
                writeSchema6Prefix(out, membership, current, job);
                out.writeInt(0); // type-41 result count
                out.writeInt(0); // lifecycle replay count
                out.writeByte(1);
            }
            Path duplicate = root.resolve("snapshot-schema-6-duplicate");
            try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(duplicate))) {
                out.writeInt(6); out.writeUTF(membership.topologyEpoch());
                out.writeUTF(membership.policyEpoch()); out.writeInt(0);
                out.writeInt(1); out.writeUTF(ControlPlaneCodec.encode(current));
                out.writeInt(0); out.writeInt(0); out.writeInt(2);
                for (int index = 0; index < 2; index++) {
                    out.writeInt(2); ControlPlaneCodec.writeParameterizedCleanupJob(out, job);
                }
                out.writeInt(0); out.writeInt(0);
            }
            EcCleanupCommands.Claim recordedClaim = recordedClaim(job);
            EcCleanupCommands.Claim mismatchedClaim = EcCleanupCommands.Claim.parameterized(
                    recordedClaim.commandId(), recordedClaim.jobId(), recordedClaim.owner(),
                    recordedClaim.processSession(), recordedClaim.occurredAt(),
                    recordedClaim.deadline().minusSeconds(1),
                    recordedClaim.claimGeneration());
            Path mismatchedPair = root.resolve("snapshot-schema-6-mismatched-pair");
            writeLifecycleSnapshot(mismatchedPair, membership, current, job,
                    ControlPlaneCodec.cleanup(mismatchedClaim));
            byte[] unknownCommand = ControlPlaneCodec.cleanup(recordedClaim);
            java.nio.ByteBuffer.wrap(unknownCommand, 1, Integer.BYTES).putInt(3);
            Path unknownCommandVersion = root.resolve(
                    "snapshot-schema-6-unknown-command-version");
            writeLifecycleSnapshot(unknownCommandVersion, membership, current, job,
                    unknownCommand);
            return rejectsSnapshot(membership, schema7, 7)
                    && rejectsSnapshot(membership, trailing, 6)
                    && rejectsSnapshot(membership, duplicate, 6)
                    && rejectsSnapshot(membership, mismatchedPair, 6)
                    && rejectsSnapshot(membership, unknownCommandVersion, 6);
        } catch (IOException | ReflectiveOperationException failure) {
            return false;
        }
    }

    private static void writeSchema6Prefix(DataOutputStream out,
                                           MembershipSnapshot membership,
                                           ObjectReferenceGeneration current,
                                           EcCleanupJob job) throws IOException {
        out.writeInt(6); out.writeUTF(membership.topologyEpoch());
        out.writeUTF(membership.policyEpoch()); out.writeInt(0);
        out.writeInt(1); out.writeUTF(ControlPlaneCodec.encode(current));
        out.writeInt(0); out.writeInt(0); out.writeInt(1); out.writeInt(2);
        ControlPlaneCodec.writeParameterizedCleanupJob(out, job);
    }

    private static EcCleanupCommands.Claim recordedClaim(EcCleanupJob job) {
        EcCleanupClaim claim = Objects.requireNonNull(job.claim(), "claimed snapshot job");
        EcCleanupEvent event = job.events().get(job.events().size() - 1);
        return EcCleanupCommands.Claim.parameterized(event.commandId(), job.jobId(),
                claim.owner(), claim.processSession(), event.occurredAt(),
                claim.deadline(), claim.claimGeneration());
    }

    private static void writeLifecycleSnapshot(
            Path path, MembershipSnapshot membership,
            ObjectReferenceGeneration current, EcCleanupJob job,
            byte[] command) throws IOException {
        try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(path))) {
            writeSchema6Prefix(out, membership, current, job);
            out.writeInt(0); // type-41 result count
            out.writeInt(1); // lifecycle replay count
            out.writeInt(command.length);
            out.write(command);
            out.writeUTF(ControlPlaneCodec.encode(job));
        }
    }

    private static MembershipSnapshot membership(ObjectReferenceGeneration current) {
        List<NodeIdentity> identities = current.replicas().stream().sorted().toList();
        List<ClusterMember> members = new ArrayList<>();
        for (int index = 0; index < identities.size(); index++) {
            members.add(new ClusterMember("voter-" + index, identities.get(index),
                    "127.0.0.1", 20000 + index, "127.0.0.1", 21000 + index,
                    "zone-" + index));
        }
        return new MembershipSnapshot(members, current.topologyEpoch(),
                current.policyEpoch());
    }

    private static Path latestSnapshot(Path root) throws IOException {
        try (java.util.stream.Stream<Path> paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().startsWith("snapshot."))
                    .filter(path -> !path.getFileName().toString().endsWith(".md5"))
                    .max(Comparator.comparingLong(path -> {
                        String name = path.getFileName().toString();
                        return Long.parseLong(name.substring(name.lastIndexOf('_') + 1));
                    })).orElseThrow(() -> new IOException(
                            "latest Ratis snapshot is absent beneath " + root));
        }
    }

    private static boolean rejectsSnapshot(MembershipSnapshot membership, Path path,
                                           long index)
            throws ReflectiveOperationException, IOException {
        MD5FileUtil.computeAndSaveMd5ForFile(path.toFile());
        SingleFileSnapshotInfo snapshot = new SingleFileSnapshotInfo(
                new FileInfo(path, MD5FileUtil.readStoredMd5ForFile(path.toFile())),
                TermIndex.valueOf(1, index));
        ClusterControlStateMachine machine = new ClusterControlStateMachine(membership);
        Method load = ClusterControlStateMachine.class.getDeclaredMethod(
                "loadSnapshot", SingleFileSnapshotInfo.class);
        load.setAccessible(true);
        try { load.invoke(machine, snapshot); return false; }
        catch (java.lang.reflect.InvocationTargetException expected) {
            return expected.getCause() instanceof IOException;
        }
    }

    private static void writeEmptySnapshot(Path path, MembershipSnapshot membership,
                                           int version) throws IOException {
        try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(path))) {
            out.writeInt(version); out.writeUTF(membership.topologyEpoch());
            out.writeUTF(membership.policyEpoch()); out.writeInt(0); out.writeInt(0);
            out.writeInt(0); out.writeInt(0); out.writeInt(0);
            if (version >= 5) out.writeInt(0);
            if (version >= 6) out.writeInt(0);
        }
    }

    private static byte[] historicalCommand(EcCleanupCommands.Command command) {
        return write(out -> {
            out.writeByte(switch (command) {
                case EcCleanupCommands.Claim ignored -> 42;
                case EcCleanupCommands.AuthorizeDeletion ignored -> 43;
                case EcCleanupCommands.Complete ignored -> 44;
                case EcCleanupCommands.Block ignored -> 45;
                case EcCleanupCommands.Retire ignored -> 41;
            });
            out.writeInt(1); out.writeUTF(command.commandId());
            out.writeUTF(command.jobId().value()); writeInstant(out, command.occurredAt());
            switch (command) {
                case EcCleanupCommands.Claim value -> {
                    out.writeUTF(value.owner().toString()); out.writeUTF(value.processSession());
                    writeInstant(out, value.deadline());
                }
                case EcCleanupCommands.AuthorizeDeletion value -> {
                    out.writeLong(value.claimGeneration());
                    out.writeUTF(value.owner().toString()); out.writeUTF(value.processSession());
                    out.writeUTF(value.deletionToken());
                }
                case EcCleanupCommands.Complete value -> {
                    out.writeUTF(value.deletionToken()); out.writeUTF(value.reason());
                }
                case EcCleanupCommands.Block value -> {
                    out.writeLong(value.claimGeneration());
                    out.writeUTF(value.owner().toString()); out.writeUTF(value.processSession());
                    out.writeUTF(value.reason());
                }
                case EcCleanupCommands.Retire ignored -> throw new IOException();
            }
        });
    }

    private static byte[] historicalQuery(EcCleanupJobQuery query) {
        return write(out -> {
            out.writeByte(52); out.writeInt(1); out.writeUTF(query.target().toString());
            List<EcCleanupState> states = query.states().stream().sorted().toList();
            out.writeInt(states.size());
            for (EcCleanupState state : states) out.writeUTF(state.name());
            writeInstant(out, query.eligibleAt()); out.writeInt(query.limit());
        });
    }

    private static boolean rejects(byte[] bytes) {
        try { ControlPlaneCodec.readCommand(bytes); return false; }
        catch (IllegalArgumentException expected) { return true; }
    }
    private static void writeInstant(DataOutputStream out, Instant value)
            throws IOException {
        out.writeLong(value.getEpochSecond()); out.writeInt(value.getNano());
    }
    private static byte[] write(IoWriter writer) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bytes)) { writer.write(out); }
            return bytes.toByteArray();
        } catch (IOException impossible) { throw new UncheckedIOException(impossible); }
    }
    @FunctionalInterface private interface IoWriter {
        void write(DataOutputStream out) throws IOException;
    }
}
