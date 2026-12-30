package com.example.magrathea.cluster.data.grpc;

import com.example.magrathea.cluster.protocol.v1.*;
import com.example.magrathea.storageengine.cluster.application.*;
import com.google.protobuf.ByteString;
import io.grpc.*;
import io.grpc.netty.shaded.io.grpc.netty.*;
import io.grpc.netty.shaded.io.netty.channel.nio.NioEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.socket.nio.NioSocketChannel;
import io.grpc.netty.shaded.io.netty.util.concurrent.EventExecutor;
import io.grpc.stub.*;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** Async grpc-java adapter using readiness-gated output, finite off-callback disk repair writer, and cancellable deadlines; no blocking stub. */
public final class GrpcReplicaClient implements ReplicaTransferPort, AutoCloseable {
    private static final int REPAIR_WRITER_QUEUE_CAPACITY = 64;
    private final ManagedChannel channel;
    private final NioEventLoopGroup eventLoopGroup;
    private final ThreadPoolExecutor callExecutor;
    private final ThreadPoolExecutor producer;
    private final ThreadPoolExecutor repairWriter;
    private final ReplicaTransferLimits limits;
    private final NodeIdentity expectedServer;
    private final NodeIdentity localIdentity;
    public GrpcReplicaClient(InetSocketAddress address, ReplicaTlsConfig tls, NodeIdentity expectedServer) throws IOException {
        this(address,tls,expectedServer,ReplicaTransferLimits.defaults());
    }
    public GrpcReplicaClient(InetSocketAddress address, ReplicaTlsConfig tls, NodeIdentity expectedServer, ReplicaTransferLimits limits) throws IOException {
        this.limits=limits;
        this.expectedServer=expectedServer;
        this.localIdentity=tls.localIdentity();
        var ssl=GrpcSslContexts.forClient().keyManager(tls.certificateChain().toFile(),tls.privateKey().toFile())
                .trustManager(tls.trustCertificate().toFile()).build();
        eventLoopGroup = new NioEventLoopGroup(
                1, Thread.ofPlatform().name("replica-client-nio-", 0).factory());
        for (EventExecutor exec : eventLoopGroup) {
            exec.submit(() -> {});
        }
        callExecutor = new ThreadPoolExecutor(
                2, 2, 0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(),
                Thread.ofPlatform().name("replica-client-call-", 0).factory());
        callExecutor.prestartAllCoreThreads();
        channel=NettyChannelBuilder.forAddress(address)
                .eventLoopGroup(eventLoopGroup)
                .channelType(NioSocketChannel.class)
                .executor(callExecutor)
                .sslContext(ssl)
                .overrideAuthority(expectedServer.toString())
                .maxInboundMessageSize(limits.maxInboundMessageBytes())
                .build();
        producer = new ThreadPoolExecutor(
                1, 1, 0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(),
                Thread.ofPlatform().name("replica-data-producer-", 0).factory());
        producer.prestartAllCoreThreads();
        repairWriter=new ThreadPoolExecutor(
                1,
                1,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(REPAIR_WRITER_QUEUE_CAPACITY),
                Thread.ofPlatform().name("replica-repair-writer-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
        repairWriter.prestartAllCoreThreads();
    }

    @Override public CompletionStage<TransferResult> stage(TransferRequest request, LocalArtifactPort.Source source) {
        if(request.deadline().compareTo(limits.maximumRpcDeadline())>0) throw new IllegalArgumentException("RPC deadline exceeds configured finite maximum");
        CompletableFuture<TransferResult> result=new CompletableFuture<>();
        var stub=ReplicaTransferServiceGrpc.newStub(channel).withDeadlineAfter(request.deadline().toNanos(),TimeUnit.NANOSECONDS);
        AtomicBoolean started=new AtomicBoolean();
        ClientResponseObserver<StageReplicaRequest,StageReplicaResponse> response=new ClientResponseObserver<>() {
            ClientCallStreamObserver<StageReplicaRequest> call;
            public void beforeStart(ClientCallStreamObserver<StageReplicaRequest> stream) {
                call=stream; stream.setOnReadyHandler(()->{if(started.compareAndSet(false,true))producer.execute(()->send(stream));});
                result.whenComplete((v,e)->{if(result.isCancelled())stream.cancel("application cancellation",null);});
            }
            private void send(ClientCallStreamObserver<StageReplicaRequest> stream) {
                try {
                    awaitReady(stream,result);
                    var metadata=ReplicaStageMetadata.newBuilder().setOperationId(request.operationId()).setArtifactId(request.artifactId())
                            .setTargetNodeId(request.targetNode().toString()).setExpectedLength(request.expectedLength())
                            .setExpectedSha256(ByteString.copyFrom(request.expectedSha256())).setTopologyEpoch(request.topologyEpoch()).setPolicyEpoch(request.policyEpoch()).build();
                    stream.onNext(StageReplicaRequest.newBuilder().setMetadata(metadata).build());
                    long offset=0;
                    while(offset<request.expectedLength()) {
                        if(Context.current().isCancelled()||result.isCancelled())throw Status.CANCELLED.asRuntimeException();
                        ByteBuffer frame=ByteBuffer.allocate(limits.maxFrameBytes()); int n=source.read(frame);
                        if(n<0)break; frame.flip();byte[] bytes=new byte[n];frame.get(bytes);awaitReady(stream,result);
                        stream.onNext(StageReplicaRequest.newBuilder().setPayload(ReplicaPayloadFrame.newBuilder().setOffset(offset).setPayload(ByteString.copyFrom(bytes))).build());offset+=n;
                    }
                    source.close(); stream.onCompleted();
                } catch(Throwable failure){try{source.close();}catch(IOException ignored){}stream.cancel("source or transfer failed",failure);result.completeExceptionally(failure);}
            }
            public void onNext(StageReplicaResponse r) { result.complete(new TransferResult(r.getOperationId(),r.getArtifactId(),NodeIdentity.parse(r.getNodeId()),r.getDurableLength(),r.getDurableSha256().toByteArray(),r.getTopologyEpoch(),r.getPolicyEpoch(),false)); }
            public void onError(Throwable failure) { result.completeExceptionally(failure); }
            public void onCompleted() { if(!result.isDone())result.completeExceptionally(new TransferException(TransferError.PROTOCOL_ERROR,"missing durable response")); }
        };
        stub.stage(response);
        return result;
    }

    /** Probes the UUID-bound internal health service through the same mTLS channel. */
    public CompletionStage<Boolean> health(Duration deadline) {
        if (deadline == null || deadline.isZero() || deadline.isNegative()) {
            throw new IllegalArgumentException("health deadline must be positive");
        }
        CompletableFuture<Boolean> result = new CompletableFuture<>();
        var stub = ClusterHealthServiceGrpc.newStub(channel)
                .withDeadlineAfter(deadline.toNanos(), TimeUnit.NANOSECONDS);
        stub.check(HealthCheckRequest.newBuilder()
                        .setExpectedNodeId(expectedServer.toString()).build(),
                new StreamObserver<>() {
                    @Override public void onNext(HealthCheckResponse response) {
                        result.complete(response.getNodeId().equals(expectedServer.toString())
                                && response.getStatus()
                                == HealthCheckResponse.ServingStatus.SERVING);
                    }
                    @Override public void onError(Throwable failure) {
                        result.complete(false);
                    }
                    @Override public void onCompleted() {
                        if (!result.isDone()) result.complete(false);
                    }
                });
        return result;
    }

    /** Obtains one command-bound control-identity time attestation from the UUID-bound peer. */
    public CompletionStage<MaintenanceTimeAttestation> attestTime(
            MaintenanceTimeChallenge challenge,
            Duration deadline) {
        if (challenge == null || !challenge.owner().equals(localIdentity)) {
            throw new IllegalArgumentException(
                    "maintenance time challenge owner must be the local mTLS identity");
        }
        if (deadline == null || deadline.isZero() || deadline.isNegative()
                || deadline.compareTo(limits.maximumRpcDeadline()) > 0) {
            throw new IllegalArgumentException(
                    "maintenance time attestation deadline must be positive and finite");
        }
        MaintenanceTimeAttestationRequest.Action action = switch (
                challenge.action()) {
            case ACQUIRE -> MaintenanceTimeAttestationRequest.Action.ACQUIRE;
            case RECOVER_EXPIRED -> MaintenanceTimeAttestationRequest.Action
                    .RECOVER_EXPIRED;
            case EXPIRE -> MaintenanceTimeAttestationRequest.Action.EXPIRE;
        };
        MaintenanceTimeAttestationRequest request =
                MaintenanceTimeAttestationRequest.newBuilder()
                        .setExpectedNodeId(expectedServer.toString())
                        .setAction(action)
                        .setCommandId(challenge.commandId())
                        .setTaskId(challenge.taskId())
                        .setCycleDueEpochSecond(
                                challenge.cycleDue().getEpochSecond())
                        .setCycleDueNano(challenge.cycleDue().getNano())
                        .setOwnerNodeId(challenge.owner().toString())
                        .setProcessSession(challenge.processSession())
                        .setLeaderTerm(challenge.leaderTerm())
                        .setFencingToken(challenge.fencingToken())
                        .setDeadlineEpochSecond(
                                challenge.deadline().getEpochSecond())
                        .setDeadlineNano(challenge.deadline().getNano())
                        .build();
        CompletableFuture<MaintenanceTimeAttestation> result =
                new CompletableFuture<>();
        ClusterHealthServiceGrpc.newStub(channel)
                .withDeadlineAfter(deadline.toNanos(), TimeUnit.NANOSECONDS)
                .attestTime(request, new StreamObserver<>() {
                    @Override
                    public void onNext(
                            MaintenanceTimeAttestationResponse response) {
                        if (!response.getNodeId().equals(
                                expectedServer.toString())) {
                            result.completeExceptionally(new TransferException(
                                    TransferError.IDENTITY_MISMATCH,
                                    "maintenance time peer identity mismatch"));
                            return;
                        }
                        try {
                            result.complete(new MaintenanceTimeAttestation(
                                    expectedServer,
                                    Instant.ofEpochSecond(
                                            response.getObservedAtEpochSecond(),
                                            response.getObservedAtNano()),
                                    Base64.getEncoder().encodeToString(
                                            response.getCertificateDer()
                                                    .toByteArray()),
                                    Base64.getEncoder().encodeToString(
                                            response.getSignature()
                                                    .toByteArray())));
                        } catch (IllegalArgumentException malformed) {
                            result.completeExceptionally(new TransferException(
                                    TransferError.PROTOCOL_ERROR,
                                    "maintenance time response is malformed"));
                        }
                    }

                    @Override public void onError(Throwable failure) {
                        result.completeExceptionally(failure);
                    }

                    @Override public void onCompleted() {
                        if (!result.isDone()) {
                            result.completeExceptionally(new TransferException(
                                    TransferError.PROTOCOL_ERROR,
                                    "maintenance time response is absent"));
                        }
                    }
                });
        return result;
    }

    /** ADR 0107: obtains one policy-bound V2 time attestation from the UUID-bound peer. */
    public CompletionStage<MaintenanceTimeAttestation> attestTimeV2(
            MaintenanceTimeChallengeV2 challenge,
            Duration deadline) {
        if (challenge == null || !challenge.owner().equals(localIdentity)) {
            throw new IllegalArgumentException(
                    "maintenance time v2 challenge owner must be the local mTLS identity");
        }
        if (deadline == null || deadline.isZero() || deadline.isNegative()
                || deadline.compareTo(limits.maximumRpcDeadline()) > 0) {
            throw new IllegalArgumentException(
                    "maintenance time v2 attestation deadline must be positive and finite");
        }
        MaintenanceTimeAttestationV2Request request =
                MaintenanceTimeAttestationV2Request.newBuilder()
                        .setExpectedNodeId(expectedServer.toString())
                        .setCommandId(challenge.commandId())
                        .setTaskId(challenge.taskId())
                        .setUploadId(challenge.uploadId())
                        .setOwnerNodeId(challenge.owner().toString())
                        .setProcessSession(challenge.processSession())
                        .setLeaderTerm(challenge.leaderTerm())
                        .setFencingToken(challenge.fencingToken())
                        .setCycleDueEpochSecond(
                                challenge.cycleDue().getEpochSecond())
                        .setCycleDueNano(challenge.cycleDue().getNano())
                        .setDeadlineEpochSecond(
                                challenge.deadline().getEpochSecond())
                        .setDeadlineNano(challenge.deadline().getNano())
                        .setExpectedRevision(challenge.expectedRevision())
                        .setPolicyVersion(challenge.policyVersion())
                        .setPolicyDigest(
                                ByteString.copyFrom(challenge.policyDigest()))
                        .build();
        CompletableFuture<MaintenanceTimeAttestation> result =
                new CompletableFuture<>();
        ClusterHealthServiceGrpc.newStub(channel)
                .withDeadlineAfter(deadline.toNanos(), TimeUnit.NANOSECONDS)
                .attestTimeV2(request, new StreamObserver<>() {
                    @Override
                    public void onNext(
                            MaintenanceTimeAttestationResponse response) {
                        observeAttestation(result, response);
                    }

                    @Override public void onError(Throwable failure) {
                        result.completeExceptionally(failure);
                    }

                    @Override public void onCompleted() {
                        if (!result.isDone()) {
                            result.completeExceptionally(new TransferException(
                                    TransferError.PROTOCOL_ERROR,
                                    "maintenance time v2 response is absent"));
                        }
                    }
                });
        return result;
    }

    private void observeAttestation(
            CompletableFuture<MaintenanceTimeAttestation> result,
            MaintenanceTimeAttestationResponse response) {
        if (!response.getNodeId().equals(expectedServer.toString())) {
            result.completeExceptionally(new TransferException(
                    TransferError.IDENTITY_MISMATCH,
                    "maintenance time peer identity mismatch"));
            return;
        }
        try {
            result.complete(new MaintenanceTimeAttestation(
                    expectedServer,
                    Instant.ofEpochSecond(
                            response.getObservedAtEpochSecond(),
                            response.getObservedAtNano()),
                    Base64.getEncoder().encodeToString(
                            response.getCertificateDer().toByteArray()),
                    Base64.getEncoder().encodeToString(
                            response.getSignature().toByteArray())));
        } catch (IllegalArgumentException malformed) {
            result.completeExceptionally(new TransferException(
                    TransferError.PROTOCOL_ERROR,
                    "maintenance time response is malformed"));
        }
    }

    /** Probes one committed artifact on the UUID-bound peer without transferring payload bytes. */
    public CompletionStage<LocalArtifactPort.ArtifactProbe> probe(
            String artifactId,
            long expectedLength,
            String expectedSha256,
            Duration deadline) {
        if (artifactId == null || artifactId.isBlank()
                || expectedLength < 0
                || expectedSha256 == null
                || !expectedSha256.matches("[0-9a-fA-F]{64}")) {
            throw new IllegalArgumentException("complete artifact probe identity is required");
        }
        if (deadline == null || deadline.isZero() || deadline.isNegative()
                || deadline.compareTo(limits.maximumRpcDeadline()) > 0) {
            throw new IllegalArgumentException(
                    "artifact probe deadline must be positive and finite");
        }
        CompletableFuture<LocalArtifactPort.ArtifactProbe> result =
                new CompletableFuture<>();
        var stub = ClusterHealthServiceGrpc.newStub(channel)
                .withDeadlineAfter(deadline.toNanos(), TimeUnit.NANOSECONDS);
        ArtifactProbeRequest request = ArtifactProbeRequest.newBuilder()
                .setExpectedNodeId(expectedServer.toString())
                .setArtifactId(artifactId)
                .setExpectedLength(expectedLength)
                .setExpectedSha256(expectedSha256.toLowerCase(java.util.Locale.ROOT))
                .build();
        stub.probeArtifact(request, new StreamObserver<>() {
            @Override public void onNext(ArtifactProbeResponse response) {
                if (!response.getNodeId().equals(expectedServer.toString())) {
                    result.completeExceptionally(new TransferException(
                            TransferError.IDENTITY_MISMATCH,
                            "artifact probe peer identity mismatch"));
                    return;
                }
                LocalArtifactPort.ArtifactProbe.Status status = switch (
                        response.getStatus()) {
                    case MISSING -> LocalArtifactPort.ArtifactProbe.Status.MISSING;
                    case EXACT -> LocalArtifactPort.ArtifactProbe.Status.EXACT;
                    case INVALID -> LocalArtifactPort.ArtifactProbe.Status.INVALID;
                    default -> null;
                };
                if (status == null) {
                    result.completeExceptionally(new TransferException(
                            TransferError.PROTOCOL_ERROR,
                            "artifact probe response status is unspecified"));
                    return;
                }
                result.complete(new LocalArtifactPort.ArtifactProbe(
                        status, response.getActualLength(),
                        response.getActualSha256()));
            }
            @Override public void onError(Throwable failure) {
                result.completeExceptionally(failure);
            }
            @Override public void onCompleted() {
                if (!result.isDone()) {
                    result.completeExceptionally(new TransferException(
                            TransferError.PROTOCOL_ERROR,
                            "artifact probe response is absent"));
                }
            }
        });
        return result;
    }

    /**
     * Receives a server stream with manual one-message demand issued strictly after off-callback
     * disk acceptance on the finite serialized {@code replica-repair-writer} executor.
     */
    public CompletionStage<TransferResult> read(TransferRequest request, LocalArtifactPort.RepairSink sink) {
        if (request.deadline().compareTo(limits.maximumRpcDeadline()) > 0) {
            throw new IllegalArgumentException("RPC deadline exceeds configured finite maximum");
        }
        CompletableFuture<TransferResult> result = new CompletableFuture<>();
        var stub = ReplicaTransferServiceGrpc.newStub(channel)
                .withDeadlineAfter(request.deadline().toNanos(), TimeUnit.NANOSECONDS);
        Object callLock = new Object();
        AtomicBoolean terminated = new AtomicBoolean(false);
        AtomicBoolean sinkClosed = new AtomicBoolean(false);
        Runnable abortSinkOnce = () -> {
            if (sinkClosed.compareAndSet(false, true)) {
                sink.abort();
            }
        };
        ClientResponseObserver<ReadReplicaRequest, ReplicaPayloadFrame> observer = new ClientResponseObserver<>() {
            ClientCallStreamObserver<ReadReplicaRequest> call;

            @Override
            public void beforeStart(ClientCallStreamObserver<ReadReplicaRequest> stream) {
                synchronized (callLock) {
                    call = stream;
                    stream.disableAutoRequestWithInitial(1);
                }
                result.whenComplete((v, e) -> {
                    if (result.isCancelled() && terminated.compareAndSet(false, true)) {
                        synchronized (callLock) {
                            stream.cancel("application cancellation", null);
                        }
                        dispatchRepairTask(abortSinkOnce);
                    }
                });
            }

            @Override
            public void onNext(ReplicaPayloadFrame frame) {
                if (terminated.get()) {
                    return;
                }
                if (frame.getPayload().size() > limits.maxFrameBytes()) {
                    failFromCallback(new IOException("oversize frame"), "disk acceptance failed");
                    return;
                }
                long offset = frame.getOffset();
                byte[] payloadBytes = frame.getPayload().toByteArray();
                try {
                    repairWriter.execute(() -> {
                        if (terminated.get()) {
                            return;
                        }
                        try {
                            sink.accept(offset, ByteBuffer.wrap(payloadBytes));
                            if (!terminated.get()) {
                                synchronized (callLock) {
                                    call.request(1);
                                }
                            }
                        } catch (Throwable failure) {
                            if (terminated.compareAndSet(false, true)) {
                                try {
                                    abortSinkOnce.run();
                                } finally {
                                    synchronized (callLock) {
                                        if (call != null) {
                                            call.cancel("disk acceptance failed", failure);
                                        }
                                    }
                                    result.completeExceptionally(failure);
                                }
                            }
                        }
                    });
                } catch (RejectedExecutionException rejected) {
                    failFromCallback(rejected, "repair writer saturated or closed");
                }
            }

            @Override
            public void onError(Throwable failure) {
                if (terminated.compareAndSet(false, true)) {
                    dispatchRepairTask(() -> {
                        try {
                            abortSinkOnce.run();
                        } finally {
                            result.completeExceptionally(failure);
                        }
                    });
                }
            }

            @Override
            public void onCompleted() {
                if (terminated.get()) {
                    return;
                }
                try {
                    repairWriter.execute(() -> {
                        if (!terminated.compareAndSet(false, true)) {
                            return;
                        }
                        try {
                            TransferResult verified = sink.verify();
                            sinkClosed.set(true);
                            result.complete(verified);
                        } catch (Throwable failure) {
                            try {
                                abortSinkOnce.run();
                            } finally {
                                result.completeExceptionally(failure);
                            }
                        }
                    });
                } catch (RejectedExecutionException rejected) {
                    failFromCallback(rejected, "repair writer saturated or closed");
                }
            }

            private void failFromCallback(Throwable failure, String cancelReason) {
                if (terminated.compareAndSet(false, true)) {
                    synchronized (callLock) {
                        if (call != null) {
                            call.cancel(cancelReason, failure);
                        }
                    }
                    dispatchRepairTask(() -> {
                        try {
                            abortSinkOnce.run();
                        } finally {
                            result.completeExceptionally(failure);
                        }
                    });
                }
            }
        };
        stub.read(
                ReadReplicaRequest.newBuilder()
                        .setArtifactId(request.artifactId())
                        .setExpectedLength(request.expectedLength())
                        .setExpectedSha256(ByteString.copyFrom(request.expectedSha256()))
                        .build(),
                observer);
        return result;
    }

    private void dispatchRepairTask(Runnable task) {
        try {
            repairWriter.execute(task);
        } catch (RejectedExecutionException ignored) {
            task.run();
        }
    }

    private static void awaitReady(ClientCallStreamObserver<?> stream, CompletableFuture<?> result) throws InterruptedException {
        while(!stream.isReady()){if(result.isDone())throw Status.CANCELLED.asRuntimeException();Thread.sleep(1);}
    }
    @Override public void close(){
        channel.shutdownNow();
        try{channel.awaitTermination(5,TimeUnit.SECONDS);}catch(InterruptedException e){Thread.currentThread().interrupt();}
        producer.shutdownNow();
        repairWriter.shutdownNow();
        callExecutor.shutdownNow();
        eventLoopGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS);
    }
}
