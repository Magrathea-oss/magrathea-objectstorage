package com.example.magrathea.cluster.data.grpc;

import com.example.magrathea.storageengine.cluster.application.EcShardReference;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import com.example.magrathea.storageengine.fault.application.CommittedEcShardTarget;
import com.example.magrathea.storageengine.fault.application.FaultAction;
import com.example.magrathea.storageengine.fault.application.FaultDecision;
import com.example.magrathea.storageengine.fault.application.FaultEvent;
import com.example.magrathea.storageengine.fault.application.FaultInjectionException;
import com.example.magrathea.storageengine.fault.application.FaultOutcome;
import com.example.magrathea.storageengine.fault.application.FaultOutcomeCode;
import com.example.magrathea.storageengine.fault.application.StorageFaultInjectionPort;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Applies only exact committed EC shard actions on one finite filesystem executor. */
public final class CommittedEcShardFaultAdapter implements AutoCloseable {
    private static final int EXECUTOR_QUEUE_CAPACITY = 4;
    private static final String PRISTINE_FILE = "pristine.artifact";
    private static final String TARGET_SIDECAR = "target.identity";

    private final StorageFaultInjectionPort port;
    private final FileLocalArtifactStore store;
    private final NodeIdentity localNode;
    private final Path publishedRoot;
    private final Path quarantineRoot;
    private final ThreadPoolExecutor executor;
    private final ExecutionGate executionGate;
    private final Map<String, AppliedState> applied = new LinkedHashMap<>();
    private volatile boolean closed;

    public CommittedEcShardFaultAdapter(
            StorageFaultInjectionPort port,
            FileLocalArtifactStore store,
            NodeIdentity localNode,
            Path quarantineRoot) throws IOException {
        this(port, store, localNode, quarantineRoot, ExecutionGate.none());
    }

    public CommittedEcShardFaultAdapter(
            StorageFaultInjectionPort port,
            FileLocalArtifactStore store,
            NodeIdentity localNode,
            Path quarantineRoot,
            ExecutionGate executionGate) throws IOException {
        this.port = Objects.requireNonNull(port, "port");
        this.store = Objects.requireNonNull(store, "store");
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.publishedRoot = store.publishedRoot().toAbsolutePath().normalize();
        this.quarantineRoot = Objects.requireNonNull(quarantineRoot, "quarantineRoot")
                .toAbsolutePath().normalize();
        this.executionGate = Objects.requireNonNull(executionGate, "executionGate");
        ensureSafeRoot(publishedRoot, false);
        ensureSafeRoot(this.quarantineRoot, true);
        this.executor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(EXECUTOR_QUEUE_CAPACITY), runnable -> {
                    Thread thread = new Thread(runnable, "committed-ec-fault-io");
                    thread.setDaemon(true);
                    return thread;
                }, new ThreadPoolExecutor.AbortPolicy());
    }

    public synchronized CompletionStage<ActionResult> apply(
            ObjectReferenceGeneration authoritativeReference, FaultEvent event) {
        Objects.requireNonNull(authoritativeReference, "authoritativeReference");
        Objects.requireNonNull(event, "event");
        if (closed) {
            return CompletableFuture.failedFuture(new FaultInjectionException(
                    FaultInjectionException.Code.ACTION_FAILED,
                    "committed-shard fault adapter is closed"));
        }
        FaultDecision decision = port.evaluate(event);
        if (decision instanceof FaultDecision.NoFault noFault) {
            return CompletableFuture.completedFuture(new ActionResult(
                    noFault.decisionId(), FaultDecision.Status.NO_FAULT, null));
        }
        FaultDecision.Fire fire = (FaultDecision.Fire) decision;
        synchronized (applied) {
            AppliedState prior = applied.get(fire.decisionId());
            if (prior != null) return CompletableFuture.completedFuture(prior.result());
        }
        return submit(() -> {
            executionGate.await();
            synchronized (applied) {
                AppliedState prior = applied.get(fire.decisionId());
                if (prior != null) return prior.result();
            }
            return applyOnFilesystem(authoritativeReference, event, fire);
        });
    }

    public CompletionStage<Void> restoreAll() {
        if (executor.isShutdown()) return CompletableFuture.completedFuture(null);
        return submit(() -> {
            List<AppliedState> states;
            synchronized (applied) {
                states = new ArrayList<>(applied.values());
            }
            states.sort(Comparator.comparing(state -> state.result().decisionId()));
            for (AppliedState state : states) restore(state);
            synchronized (applied) {
                applied.clear();
            }
            deleteIfEmpty(quarantineRoot);
            if (Files.isDirectory(quarantineRoot.getParent())) {
                forceDirectory(quarantineRoot.getParent());
            }
            return null;
        });
    }

    public int queuedTasks() {
        return executor.getQueue().size();
    }

    public int queueCapacity() {
        return EXECUTOR_QUEUE_CAPACITY;
    }

    public int appliedCount() {
        synchronized (applied) {
            return applied.size();
        }
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        try {
            restoreAll().toCompletableFuture().join();
        } catch (RuntimeException failure) {
            throw new FaultInjectionException(FaultInjectionException.Code.RESTORATION_FAILED,
                    "lifecycle-owned committed-shard restoration failed", failure);
        } finally {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(5, TimeUnit.SECONDS)) executor.shutdownNow();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                executor.shutdownNow();
            }
        }
    }

    private ActionResult applyOnFilesystem(
            ObjectReferenceGeneration reference, FaultEvent event, FaultDecision.Fire fire) {
        TargetResolution resolution;
        try {
            resolution = resolve(reference, event.target(), fire);
        } catch (TargetMismatch mismatch) {
            FaultOutcome outcome = new FaultOutcome(fire.decisionId(),
                    FaultOutcomeCode.REJECTED_TARGET_MISMATCH);
            port.recordOutcome(outcome);
            return new ActionResult(fire.decisionId(), FaultDecision.Status.FIRED,
                    outcome.code());
        }

        Path decisionRoot = quarantineRoot.resolve(fire.decisionId()).normalize();
        Path pristine = decisionRoot.resolve(PRISTINE_FILE);
        Path sidecar = decisionRoot.resolve(TARGET_SIDECAR);
        try {
            Files.createDirectory(decisionRoot);
            writeSidecar(sidecar, event.target());
            if (fire.action() == FaultAction.MAKE_COMMITTED_EC_SHARD_UNAVAILABLE) {
                Files.move(resolution.path(), pristine, StandardCopyOption.ATOMIC_MOVE);
                forceDirectory(publishedRoot);
                forceDirectory(decisionRoot);
            } else {
                preservePristine(resolution.path(), pristine);
                mutate(resolution.path(), fire.absoluteOffset(), fire.xorMask());
            }
            AppliedState state = new AppliedState(
                    new ActionResult(fire.decisionId(), FaultDecision.Status.FIRED,
                            FaultOutcomeCode.APPLIED),
                    fire.action(), resolution.path(), pristine, sidecar, decisionRoot,
                    event.target());
            port.recordOutcome(new FaultOutcome(fire.decisionId(), FaultOutcomeCode.APPLIED));
            synchronized (applied) {
                applied.put(fire.decisionId(), state);
            }
            return state.result();
        } catch (IOException | RuntimeException failure) {
            synchronized (applied) {
                applied.remove(fire.decisionId());
            }
            try {
                restoreAfterFailedApply(resolution.path(), pristine, event.target(),
                        fire.decisionId());
                cleanupDecisionDirectory(sidecar, pristine, decisionRoot);
            } catch (RuntimeException | IOException restorationFailure) {
                failure.addSuppressed(restorationFailure);
            }
            try {
                port.recordOutcome(new FaultOutcome(fire.decisionId(), FaultOutcomeCode.FAILED));
            } catch (RuntimeException evidenceFailure) {
                failure.addSuppressed(evidenceFailure);
            }
            throw new FaultInjectionException(FaultInjectionException.Code.ACTION_FAILED,
                    "committed-shard fault action failed", failure);
        }
    }

    private TargetResolution resolve(
            ObjectReferenceGeneration reference,
            CommittedEcShardTarget target,
            FaultDecision.Fire fire) throws TargetMismatch {
        if (!reference.erasureCoded()
                || reference.generation() != target.referenceGeneration()
                || !reference.operationId().equals(target.referenceIdentity())
                || !localNode.toString().equals(target.nodeId())
                || !fire.target().equals(target)) {
            throw new TargetMismatch();
        }
        EcShardReference shard = reference.ecShards().stream()
                .filter(candidate -> candidate.stripeIndex() == target.stripeIndex()
                        && candidate.shardIndex() == target.shardIndex())
                .findFirst().orElseThrow(TargetMismatch::new);
        if (!shard.artifactId().equals(target.artifactId())
                || !shard.location().toString().equals(target.nodeId())
                || shard.storedLength() != target.storedLength()
                || !shard.sha256().equals(target.sha256())) {
            throw new TargetMismatch();
        }
        Path path = store.publishedPath(target.artifactId()).toAbsolutePath().normalize();
        try {
            if (!path.startsWith(publishedRoot) || Files.isSymbolicLink(path)
                    || !Files.isRegularFile(path)
                    || Files.size(path) != target.storedLength()
                    || !sha256(path).equals(target.sha256())) {
                throw new TargetMismatch();
            }
        } catch (IOException failure) {
            throw new TargetMismatch();
        }
        return new TargetResolution(path);
    }

    private void restore(AppliedState state) {
        try {
            if (!Files.isRegularFile(state.pristine())
                    || Files.size(state.pristine()) != state.target().storedLength()
                    || !sha256(state.pristine()).equals(state.target().sha256())) {
                throw new IOException("pristine quarantine payload differs from committed facts");
            }
            Path staging = state.destination().resolveSibling(
                    state.destination().getFileName() + ".restore-" + state.result().decisionId());
            Files.copy(state.pristine(), staging, StandardCopyOption.REPLACE_EXISTING);
            forceFile(staging);
            Files.move(staging, state.destination(), StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            forceDirectory(publishedRoot);
            if (!sha256(state.destination()).equals(state.target().sha256())) {
                throw new IOException("restored shard checksum differs from committed facts");
            }
            cleanupDecisionDirectory(state.sidecar(), state.pristine(), state.decisionRoot());
        } catch (IOException failure) {
            throw new FaultInjectionException(FaultInjectionException.Code.RESTORATION_FAILED,
                    "committed-shard restoration failed", failure);
        }
    }

    private static void preservePristine(Path source, Path pristine) throws IOException {
        Path temporary = pristine.resolveSibling(PRISTINE_FILE + ".tmp");
        Files.copy(source, temporary);
        forceFile(temporary);
        Files.move(temporary, pristine, StandardCopyOption.ATOMIC_MOVE);
        forceDirectory(pristine.getParent());
    }

    private static void mutate(Path path, long offset, int xorMask) throws IOException {
        try (FileChannel channel = FileChannel.open(path,
                StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            ByteBuffer one = ByteBuffer.allocate(1);
            channel.position(offset);
            if (channel.read(one) != 1) throw new IOException("selected shard byte is absent");
            one.flip();
            byte mutated = (byte) ((one.get() & 0xff) ^ xorMask);
            channel.position(offset);
            while (one.hasRemaining()) one.get();
            ByteBuffer output = ByteBuffer.wrap(new byte[]{mutated});
            while (output.hasRemaining()) channel.write(output);
            channel.force(true);
        }
        forceDirectory(path.getParent());
    }

    private static void writeSidecar(
            Path sidecar, CommittedEcShardTarget target) throws IOException {
        Path temporary = sidecar.resolveSibling(TARGET_SIDECAR + ".tmp");
        Files.writeString(temporary, target.canonicalIdentity(),
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        forceFile(temporary);
        Files.move(temporary, sidecar, StandardCopyOption.ATOMIC_MOVE);
        forceDirectory(sidecar.getParent());
    }

    private static void restoreAfterFailedApply(
            Path destination,
            Path pristine,
            CommittedEcShardTarget target,
            String decisionId) throws IOException {
        if (Files.isRegularFile(pristine)
                && Files.size(pristine) == target.storedLength()
                && sha256(pristine).equals(target.sha256())) {
            Path staging = destination.resolveSibling(
                    destination.getFileName() + ".failed-restore-" + decisionId);
            Files.copy(pristine, staging, StandardCopyOption.REPLACE_EXISTING);
            forceFile(staging);
            Files.move(staging, destination, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            forceDirectory(destination.getParent());
        }
        if (!Files.isRegularFile(destination)
                || Files.size(destination) != target.storedLength()
                || !sha256(destination).equals(target.sha256())) {
            throw new IOException("failed fault action could not restore committed shard bytes");
        }
    }

    private static void cleanupDecisionDirectory(
            Path sidecar, Path pristine, Path decisionRoot) {
        try {
            Files.deleteIfExists(sidecar);
            Files.deleteIfExists(pristine);
            Path quarantine = decisionRoot.getParent();
            deleteIfEmpty(decisionRoot);
            if (Files.isDirectory(quarantine)) forceDirectory(quarantine);
        } catch (IOException failure) {
            throw new FaultInjectionException(FaultInjectionException.Code.RESTORATION_FAILED,
                    "quarantine cleanup failed", failure);
        }
    }

    private static void ensureSafeRoot(Path root, boolean create) throws IOException {
        if (create) Files.createDirectories(root);
        Path current = root.getRoot();
        for (Path part : root) {
            current = current == null ? part : current.resolve(part);
            if (Files.exists(current) && Files.isSymbolicLink(current)) {
                throw new IOException("fault storage root contains a symbolic link");
            }
        }
        if (!Files.isDirectory(root)) throw new IOException("fault storage root is not a directory");
    }

    private static void forceFile(Path path) throws IOException {
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
            channel.force(true);
        }
    }

    private static void forceDirectory(Path directory) throws IOException {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private static String sha256(Path path) throws IOException {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (var input = Files.newInputStream(path)) {
                byte[] buffer = new byte[65_536];
                for (int count; (count = input.read(buffer)) >= 0; ) {
                    digest.update(buffer, 0, count);
                }
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private <T> CompletionStage<T> submit(ThrowingSupplier<T> work) {
        CompletableFuture<T> result = new CompletableFuture<>();
        try {
            executor.execute(() -> {
                try {
                    result.complete(work.get());
                } catch (Throwable failure) {
                    result.completeExceptionally(failure);
                }
            });
        } catch (RejectedExecutionException saturated) {
            result.completeExceptionally(new FaultInjectionException(
                    FaultInjectionException.Code.EXECUTION_SATURATED,
                    "committed-shard fault executor queue is saturated", saturated));
        }
        return result;
    }

    private static void deleteIfEmpty(Path directory) throws IOException {
        if (!Files.isDirectory(directory)) return;
        try (var entries = Files.list(directory)) {
            if (entries.findAny().isEmpty()) Files.deleteIfExists(directory);
        }
    }

    private record TargetResolution(Path path) { }

    private record AppliedState(
            ActionResult result,
            FaultAction action,
            Path destination,
            Path pristine,
            Path sidecar,
            Path decisionRoot,
            CommittedEcShardTarget target) { }

    public record ActionResult(
            String decisionId,
            FaultDecision.Status decisionStatus,
            FaultOutcomeCode outcomeCode) { }

    private static final class TargetMismatch extends RuntimeException { }

    @FunctionalInterface
    public interface ExecutionGate {
        void await() throws Exception;

        static ExecutionGate none() {
            return () -> { };
        }
    }

    @FunctionalInterface
    private interface ThrowingSupplier<T> {
        T get() throws Exception;
    }
}
