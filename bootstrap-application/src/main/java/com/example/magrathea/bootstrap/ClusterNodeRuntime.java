package com.example.magrathea.bootstrap;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.Supplier;
import org.springframework.context.SmartLifecycle;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaClient;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaServer;
import com.example.magrathea.cluster.data.grpc.ReplicaTlsConfig;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferFaultPlan;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferMetrics;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferLimits;
import com.example.magrathea.cluster.data.grpc.X509MaintenanceTimeAttestationSigner;
import com.example.magrathea.storageengine.cluster.application.ClusterAntiEntropyTask;
import com.example.magrathea.storageengine.cluster.application.ClusterArtifactProbePort;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterDiscoveryCheckpoint;
import com.example.magrathea.storageengine.cluster.application.ClusterDiscoveryLeaseCoordinator;
import com.example.magrathea.storageengine.cluster.application.ClusterDynamicRebalanceService;
import com.example.magrathea.storageengine.cluster.application.ClusterEcCleanupTask;
import com.example.magrathea.storageengine.cluster.application.ClusterEcCleanupWorker;
import com.example.magrathea.storageengine.cluster.application.ClusterEcObjectReader;
import com.example.magrathea.storageengine.cluster.application.ClusterEcReadCheckpoint;
import com.example.magrathea.storageengine.cluster.application.ClusterEcReadMetrics;
import com.example.magrathea.storageengine.cluster.application.ClusterEcRebalanceCoordinator;
import com.example.magrathea.storageengine.cluster.application.ClusterEcShardHealingMetrics;
import com.example.magrathea.storageengine.cluster.application.ClusterEcShardHealingTask;
import com.example.magrathea.storageengine.cluster.application.ClusterEcShardMonitor;
import com.example.magrathea.storageengine.cluster.application.ClusterEcShardRepairWorker;
import com.example.magrathea.storageengine.cluster.application.ClusterEcWriteCoordinator;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ClusterRepairCoordinator;
import com.example.magrathea.storageengine.cluster.application.ClusterRepairMetrics;
import com.example.magrathea.storageengine.cluster.application.ClusterRepairDispatchTask;
import com.example.magrathea.storageengine.cluster.application.ClusterRepairWorker;
import com.example.magrathea.storageengine.cluster.application.ClusterWriteCoordinator;
import com.example.magrathea.storageengine.cluster.application.EcCleanupExecutionGate;
import com.example.magrathea.storageengine.cluster.application.EcCleanupMetrics;
import com.example.magrathea.storageengine.cluster.application.EcReferencePublicationService;
import com.example.magrathea.storageengine.cluster.application.EcRebalanceMetrics;
import com.example.magrathea.storageengine.cluster.application.FixedEc42Placement;
import com.example.magrathea.storageengine.cluster.application.LocalArtifactPort;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeAttestation;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallenge;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallengeV2;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProof;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProofSource;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProofV2;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeSource;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.ReferencePageQuery;
import com.example.magrathea.storageengine.cluster.application.ReferencePublicationBarrier;
import com.example.magrathea.storageengine.cluster.application.RepairExecutionGate;
import com.example.magrathea.storageengine.cluster.application.ReplicaReadPort;
import com.example.magrathea.storageengine.cluster.application.ReplicaTransferPort;
import com.example.magrathea.storageengine.cluster.application.TransferRequest;
import com.example.magrathea.storageengine.cluster.application.TransferResult;
import com.example.magrathea.storageengine.cluster.application.WeightedDynamicEcPlacement;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.SingleNodeRatisVoter;
import com.example.magrathea.storageengine.infrastructure.pipeline.BoundedClusterShardReconstructionAdapter;
import com.example.magrathea.storageengine.infrastructure.pipeline.FixedEc42ClusterShardReconstructionAdapter;

/** Spring lifecycle composition for one production JVM, one voter, and one data server. */
public final class ClusterNodeRuntime implements SmartLifecycle, AutoCloseable {
    private final ClusterProfileProperties properties;
    private final MembershipSnapshot membership;
    private final NodeIdentity localIdentity;
    private final ClusterMember localMember;
    private final FileLocalArtifactStore artifacts;
    private final SingleNodeRatisVoter voter;
    private final ClusterControlPlanePort controlPlane;
    private final ReplicaTlsConfig dataTls;
    private final ReplicaTransferFaultPlan transferFaultPlan;
    private final X509MaintenanceTimeAttestationSigner timeSigner;
    private final Map<NodeIdentity, GrpcReplicaClient> clients = new java.util.concurrent.ConcurrentHashMap<>();
    private final ReplicaTransferPort transfers;
    private final ReplicaReadPort reads;
    private final ClusterWriteCoordinator coordinator;
    private final ClusterEcWriteCoordinator ecCoordinator;
    private final String processSession;
    private final ClusterRepairMetrics repairMetrics;
    private final ClusterRepairDispatchTask repairDispatchTask;
    private final ClusterRepairCoordinator repairCoordinator;
    private final ClusterDiscoveryLeaseCoordinator discoveryLeaseCoordinator;
    private final MaintenanceTimeProofSource timeProofSource;
    private final ClusterAntiEntropyTask antiEntropyTask;
    private final ClusterEcShardHealingMetrics ecShardHealingMetrics;
    private final ClusterEcShardHealingTask ecShardHealingTask;
    private final ClusterEcReadMetrics ecReadMetrics;
    private final ClusterEcObjectReader ecObjectReader;
    private final EcRebalanceMetrics ecRebalanceMetrics;
    private final ClusterEcRebalanceCoordinator ecRebalanceCoordinator;
    private final ClusterDynamicRebalanceService dynamicRebalanceService;
    private final EcCleanupMetrics ecCleanupMetrics;
    private final ClusterEcCleanupWorker ecCleanupWorker;
    private final ClusterEcCleanupTask ecCleanupTask;
    private final Scheduler ecReconstructionScheduler;
    private volatile GrpcReplicaServer dataServer;
    private volatile boolean running;

    public ClusterNodeRuntime(ClusterProfileProperties properties) throws IOException {
        this(properties, ReplicaTransferFaultPlan.none(), ReferencePublicationBarrier.none(),
                RepairExecutionGate.open());
    }

    public ClusterNodeRuntime(
            ClusterProfileProperties properties,
            ReplicaTransferFaultPlan transferFaultPlan,
            ReferencePublicationBarrier publicationBarrier) throws IOException {
        this(properties, transferFaultPlan, publicationBarrier, RepairExecutionGate.open());
    }

    public ClusterNodeRuntime(
            ClusterProfileProperties properties,
            ReplicaTransferFaultPlan transferFaultPlan,
            ReferencePublicationBarrier publicationBarrier,
            RepairExecutionGate repairExecutionGate) throws IOException {
        this(properties, transferFaultPlan, publicationBarrier, repairExecutionGate,
                ClusterEcReadCheckpoint.none());
    }

    public ClusterNodeRuntime(
            ClusterProfileProperties properties,
            ReplicaTransferFaultPlan transferFaultPlan,
            ReferencePublicationBarrier publicationBarrier,
            RepairExecutionGate repairExecutionGate,
            ClusterEcReadCheckpoint ecReadCheckpoint) throws IOException {
        this(properties, transferFaultPlan, publicationBarrier,
                repairExecutionGate, ecReadCheckpoint,
                ClusterDiscoveryCheckpoint.none());
    }

    public ClusterNodeRuntime(
            ClusterProfileProperties properties,
            ReplicaTransferFaultPlan transferFaultPlan,
            ReferencePublicationBarrier publicationBarrier,
            RepairExecutionGate repairExecutionGate,
            ClusterEcReadCheckpoint ecReadCheckpoint,
            ClusterDiscoveryCheckpoint discoveryCheckpoint) throws IOException {
        this(properties, transferFaultPlan, publicationBarrier,
                repairExecutionGate, ecReadCheckpoint, discoveryCheckpoint,
                MaintenanceTimeSource.systemUtc());
    }

    public ClusterNodeRuntime(
            ClusterProfileProperties properties,
            ReplicaTransferFaultPlan transferFaultPlan,
            ReferencePublicationBarrier publicationBarrier,
            RepairExecutionGate repairExecutionGate,
            ClusterEcReadCheckpoint ecReadCheckpoint,
            ClusterDiscoveryCheckpoint discoveryCheckpoint,
            MaintenanceTimeSource maintenanceTimeSource) throws IOException {
        this.properties = Objects.requireNonNull(properties, "properties");
        this.transferFaultPlan = Objects.requireNonNull(transferFaultPlan, "transferFaultPlan");
        this.membership = membership(properties);
        this.localIdentity = localIdentity(properties, membership);
        this.localMember = membership.member(localIdentity);
        validateRoots(properties.getRoots());
        Files.createDirectories(properties.getRoots().getRuntime());

        Set<NodeIdentity> voters = membership.voterIdentities();
        ClusterProfileProperties.Material control = properties.getTls().getControl();
        RatisTlsConfig controlTls = new RatisTlsConfig(
                requiredFile(control.getCertificate(), "control certificate"),
                requiredFile(control.getPrivateKey(), "control private key"),
                requiredFile(control.getTrustCertificate(), "control trust certificate"),
                localIdentity,
                voters);
        this.dataTls = new ReplicaTlsConfig(
                requiredFile(properties.getTls().getData().getCertificate(), "data certificate"),
                requiredFile(properties.getTls().getData().getPrivateKey(), "data private key"),
                requiredFile(properties.getTls().getData().getTrustCertificate(), "data trust certificate"),
                localIdentity,
                voters);
        this.timeSigner = new X509MaintenanceTimeAttestationSigner(
                localIdentity,
                controlTls.certificateChain(),
                controlTls.privateKey(),
                Objects.requireNonNull(
                        maintenanceTimeSource, "maintenanceTimeSource"));
        this.artifacts = new FileLocalArtifactStore(
                properties.getRoots().getObjects(), properties.getRoots().getTemporary(), localIdentity);
        this.voter = new SingleNodeRatisVoter(
                membership, localIdentity, properties.getRoots().getIdentity(),
                properties.getRoots().getRatis(), controlTls);
        this.controlPlane = voter.controlPlane();
        try {
            for (ClusterMember member : membership.voters()) {
                if (!member.identity().equals(localIdentity)) {
                    clients.put(member.identity(), new GrpcReplicaClient(
                            member.dataAddress(), dataTls, member.identity()));
                }
            }
        } catch (RuntimeException | Error failure) {
            clients.values().forEach(GrpcReplicaClient::close);
            voter.close();
            throw failure;
        }
        this.transfers = new ReplicaTransferPort() {
            @Override
            public CompletionStage<TransferResult> stage(
                    TransferRequest request, LocalArtifactPort.Source source) {
                return client(request.targetNode()).stage(request, source);
            }

            @Override
            public CompletionStage<TransferResult> stage(
                    ClusterMember target,
                    TransferRequest request,
                    LocalArtifactPort.Source source) {
                if (!target.identity().equals(request.targetNode())) {
                    throw new IllegalArgumentException(
                            "transfer target and committed member identity differ");
                }
                return clientForMember(target).stage(request, source);
            }
        };
        this.reads = (source, request, sink) ->
                clientForMember(source).read(request, sink);
        Duration transferDeadline = positive(
                properties.getDeadlines().getTransfer(), "transfer deadline");
        this.coordinator = new ClusterWriteCoordinator(
                localIdentity, controlPlane, artifacts, transfers,
                transferDeadline,
                Objects.requireNonNull(publicationBarrier, "publicationBarrier"));
        this.ecCoordinator = new ClusterEcWriteCoordinator(
                localIdentity, controlPlane, artifacts, transfers,
                new WeightedDynamicEcPlacement(),
                new EcReferencePublicationService(controlPlane),
                publicationBarrier,
                transferDeadline);
        Duration readDeadline = positive(properties.getDeadlines().getRead(), "read deadline");
        this.processSession = UUID.randomUUID().toString();
        this.repairMetrics = new ClusterRepairMetrics();
        ClusterRepairWorker repairWorker = new ClusterRepairWorker(localIdentity, processSession,
                controlPlane, artifacts, reads, readDeadline,
                Objects.requireNonNull(repairExecutionGate, "repairExecutionGate"),
                repairMetrics, Clock.systemUTC());
        this.repairDispatchTask = new ClusterRepairDispatchTask(
                localIdentity, controlPlane, repairWorker, Clock.systemUTC());
        this.repairCoordinator = new ClusterRepairCoordinator(
                localIdentity, controlPlane, repairMetrics, Clock.systemUTC());
        Duration timeAttestationDeadline = positive(
                properties.getDeadlines().getTimeAttestation(),
                "maintenance time attestation deadline");
        if (timeAttestationDeadline.compareTo(
                ReplicaTransferLimits.defaults().maximumRpcDeadline()) > 0) {
            throw new IllegalArgumentException(
                    "maintenance time attestation deadline exceeds internal RPC maximum");
        }
        MaintenanceTimeProofSource timeProofSource =
                new MaintenanceTimeProofSource() {
                    @Override
                    public Mono<MaintenanceTimeProof> prove(
                            com.example.magrathea.storageengine.cluster.application
                                    .MaintenanceTimeChallenge challenge) {
                        return collectMaintenanceTimeAttestations(
                                        () -> timeSigner.attest(challenge),
                                        client -> client.attestTime(
                                                challenge, timeAttestationDeadline))
                                .map(attestations -> new MaintenanceTimeProof(
                                        challenge, attestations));
                    }

                    @Override
                    public Mono<MaintenanceTimeProofV2> proveV2(
                            MaintenanceTimeChallengeV2 challenge) {
                        return collectMaintenanceTimeAttestations(
                                        () -> timeSigner.attest(challenge),
                                        client -> client.attestTimeV2(
                                                challenge, timeAttestationDeadline))
                                .map(attestations -> new MaintenanceTimeProofV2(
                                        challenge, attestations));
                    }
                };
        this.timeProofSource = timeProofSource;
        this.discoveryLeaseCoordinator = new ClusterDiscoveryLeaseCoordinator(
                localIdentity, processSession, controlPlane, Clock.systemUTC(),
                timeProofSource);
        ClusterProfileProperties.AntiEntropy antiEntropy = Objects.requireNonNull(
                properties.getAntiEntropy(), "antiEntropy");
        int antiEntropyPageSize = antiEntropy.getPageSize();
        new ReferencePageQuery(null, antiEntropyPageSize);
        ClusterArtifactProbePort artifactProbes = (
                target, artifactId, expectedLength, expectedSha256, deadline) ->
                clientForMember(target).probe(
                        artifactId, expectedLength, expectedSha256, deadline);
        this.antiEntropyTask = new ClusterAntiEntropyTask(
                localIdentity, controlPlane, artifacts, repairCoordinator,
                antiEntropyPageSize,
                () -> repairDispatchTask.status().scanFailures(),
                membership, artifactProbes, readDeadline,
                Objects.requireNonNull(discoveryCheckpoint,
                        "discoveryCheckpoint"));
        this.ecShardHealingMetrics = new ClusterEcShardHealingMetrics();
        this.ecReconstructionScheduler = Schedulers.newBoundedElastic(
                1, 4, "cluster-ec-reconstruction");
        ClusterEcShardMonitor ecShardMonitor = new ClusterEcShardMonitor(
                localIdentity, controlPlane, artifacts, ecShardHealingMetrics, Clock.systemUTC());
        ClusterEcShardRepairWorker ecShardWorker = new ClusterEcShardRepairWorker(
                localIdentity, processSession, controlPlane, artifacts, reads,
                new BoundedClusterShardReconstructionAdapter(ecReconstructionScheduler),
                readDeadline, repairExecutionGate, ecShardHealingMetrics, Clock.systemUTC());
        this.ecShardHealingTask = new ClusterEcShardHealingTask(
                localIdentity, controlPlane, ecShardMonitor, ecShardWorker,
                antiEntropyPageSize);
        this.ecReadMetrics = new ClusterEcReadMetrics();
        this.ecObjectReader = new ClusterEcObjectReader(
                localIdentity, controlPlane, artifacts, reads,
                new FixedEc42ClusterShardReconstructionAdapter(ecReconstructionScheduler),
                new BoundedClusterShardReconstructionAdapter(ecReconstructionScheduler),
                readDeadline, ecReadMetrics,
                Objects.requireNonNull(ecReadCheckpoint, "ecReadCheckpoint"));
        this.ecRebalanceMetrics = new EcRebalanceMetrics();
        this.ecRebalanceCoordinator = new ClusterEcRebalanceCoordinator(
                localIdentity, controlPlane, artifacts, reads, transfers,
                transferDeadline, ecRebalanceMetrics);
        this.dynamicRebalanceService = new ClusterDynamicRebalanceService(
                localIdentity, controlPlane, ecRebalanceCoordinator, Clock.systemUTC());
        this.ecCleanupMetrics = new EcCleanupMetrics();
        this.ecCleanupWorker = new ClusterEcCleanupWorker(localIdentity, processSession,
                controlPlane, artifacts, EcCleanupExecutionGate.open(), ecCleanupMetrics,
                Clock.systemUTC(), Duration.ofSeconds(30));
        this.ecCleanupTask = new ClusterEcCleanupTask(
                localIdentity, controlPlane, ecCleanupWorker, Clock.systemUTC());
    }

    private Mono<List<MaintenanceTimeAttestation>> collectMaintenanceTimeAttestations(
            Supplier<MaintenanceTimeAttestation> localAttestation,
            Function<GrpcReplicaClient,
                    CompletionStage<MaintenanceTimeAttestation>> remoteAttestation) {
        List<Mono<MaintenanceTimeAttestation>> sources = new ArrayList<>();
        sources.add(Mono.fromCallable(localAttestation::get));
        clients.entrySet().stream().sorted(Map.Entry.comparingByKey())
                .forEach(entry -> sources.add(Mono.defer(() ->
                                Mono.fromCompletionStage(
                                        remoteAttestation.apply(entry.getValue())))
                        .onErrorResume(ignored -> Mono.empty())));
        return Flux.merge(sources)
                .collectList()
                .flatMap(attestations -> attestations.size() >= 2
                        ? Mono.just(attestations.stream()
                                .sorted(Comparator.comparing(
                                        MaintenanceTimeAttestation::signer))
                                .toList())
                        : Mono.error(new IllegalStateException(
                                "signed maintenance time quorum is unavailable")));
    }

    public NodeIdentity localIdentity() { return localIdentity; }
    public Path runtimeRoot() { return properties.getRoots().getRuntime(); }
    public MembershipSnapshot configuredMembership() { return membership; }
    public CompletionStage<Boolean> memberHealth(NodeIdentity identity, Duration deadline) {
        if (localIdentity.equals(identity)) {
            return java.util.concurrent.CompletableFuture.completedFuture(
                    isRunning() && localVoterRunning() && dataServerRunning());
        }
        return client(identity).health(deadline);
    }
    public LocalArtifactPort artifacts() { return artifacts; }
    public ClusterControlPlanePort controlPlane() { return controlPlane; }
    public ReplicaReadPort reads() { return reads; }
    public ClusterWriteCoordinator coordinator() { return coordinator; }
    public ClusterEcWriteCoordinator ecCoordinator() { return ecCoordinator; }
    public ClusterRepairCoordinator repairCoordinator() { return repairCoordinator; }
    public ClusterDiscoveryLeaseCoordinator discoveryLeaseCoordinator() {
        return discoveryLeaseCoordinator;
    }
    public MaintenanceTimeProofSource timeProofSource() {
        return timeProofSource;
    }
    public ClusterRepairMetrics repairMetrics() { return repairMetrics; }
    public ClusterRepairDispatchTask repairDispatchTask() { return repairDispatchTask; }
    public ClusterRepairDispatchTask.Status repairDispatchStatus() {
        return repairDispatchTask.status();
    }
    public ClusterAntiEntropyTask antiEntropyTask() { return antiEntropyTask; }
    public ClusterAntiEntropyTask.Status antiEntropyStatus() {
        return antiEntropyTask.status();
    }
    public ClusterEcShardHealingMetrics.Status ecShardHealingStatus() {
        return ecShardHealingMetrics.status();
    }
    public ClusterEcShardHealingTask ecShardHealingTask() { return ecShardHealingTask; }
    public ClusterEcShardHealingTask.Status ecShardHealingTaskStatus() {
        return ecShardHealingTask.status();
    }
    public ClusterEcObjectReader ecObjectReader() { return ecObjectReader; }
    public ClusterEcReadMetrics.Status ecReadStatus() { return ecReadMetrics.status(); }
    public ClusterEcRebalanceCoordinator ecRebalanceCoordinator() {
        return ecRebalanceCoordinator;
    }
    public EcRebalanceMetrics.Status ecRebalanceStatus() {
        return ecRebalanceMetrics.status();
    }
    public ClusterEcCleanupWorker ecCleanupWorker() { return ecCleanupWorker; }
    public EcCleanupMetrics.Status ecCleanupStatus() { return ecCleanupMetrics.status(); }
    public ClusterEcCleanupTask ecCleanupTask() { return ecCleanupTask; }
    public ClusterEcCleanupTask.Status ecCleanupTaskStatus() {
        return ecCleanupTask.status();
    }
    public String processSession() { return processSession; }
    public long publishedOpenCount(String artifactId) { return artifacts.publishedOpenCount(artifactId); }

    @Override
    public synchronized void start() {
        if (running) return;
        try {
            voter.startBlocking();
            dataServer = new GrpcReplicaServer(
                    localMember.dataAddress(), dataTls, artifacts,
                    new ReplicaTransferMetrics(),
                    properties.getDeadlines().getSlowReplicaAcceptance(),
                    ReplicaTransferLimits.defaults(), transferFaultPlan,
                    timeSigner).start();
            running = true;
        } catch (IOException | RuntimeException failure) {
            ecCleanupTask.close();
            ecShardHealingTask.close();
            antiEntropyTask.close();
            repairDispatchTask.close();
            ecReconstructionScheduler.dispose();
            if (dataServer != null) dataServer.close();
            dataServer = null;
            clients.values().forEach(GrpcReplicaClient::close);
            voter.close();
            throw new IllegalStateException("cannot start local cluster node " + localMember.name(), failure);
        }
    }

    /** Stops only this JVM's control voter; the replica data server remains available. */
    public synchronized void stopLocalVoter() {
        voter.close();
    }

    /** Restarts this JVM's control voter from its persisted identity and Ratis roots. */
    public synchronized void startLocalVoter() {
        if (!running) throw new IllegalStateException("cluster node runtime is not running");
        voter.startBlocking();
    }

    public synchronized boolean localVoterRunning() {
        return voter.running();
    }

    /** Constant-time local Ratis role observation used only to admit cluster discovery. */
    public synchronized boolean localVoterLeaderReady() {
        return voter.leader();
    }

    /** Current local Ratis term accompanying {@link #localVoterLeaderReady()}. */
    public synchronized long localVoterTerm() {
        return voter.currentTerm();
    }

    /** Transfers live fixed-group leadership; no membership fact changes. */
    public synchronized void transferLocalVoterLeadership(
            NodeIdentity newLeader) {
        voter.transferLeadership(newLeader);
    }

    /** Forces an immediate Ratis state-machine snapshot on this local voter. */
    public synchronized long snapshotLocalVoter() {
        return voter.snapshot();
    }

    public synchronized boolean dataServerRunning() {
        return dataServer != null;
    }

    @Override
    public synchronized void stop() {
        running = false;
        ecCleanupTask.close();
        ecShardHealingTask.close();
        antiEntropyTask.close();
        repairDispatchTask.close();
        ecReconstructionScheduler.dispose();
        if (dataServer != null) dataServer.close();
        dataServer = null;
        clients.values().forEach(GrpcReplicaClient::close);
        voter.close();
    }

    @Override
    public void stop(Runnable callback) {
        try {
            stop();
        } finally {
            callback.run();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public boolean isAutoStartup() {
        return true;
    }

    @Override
    public int getPhase() {
        return Integer.MIN_VALUE + 100;
    }

    @Override
    public void close() {
        stop();
    }

    private GrpcReplicaClient client(NodeIdentity identity) {
        GrpcReplicaClient client = clients.get(identity);
        if (client != null) {
            return client;
        }
        MembershipSnapshot live = controlPlane.membership().block(Duration.ofSeconds(5));
        if (live != null && live.voterIdentities().contains(identity)) {
            return clientForMember(live.member(identity));
        }
        throw new IllegalArgumentException(
                "no remote replica client for fixed member " + identity);
    }

    public GrpcReplicaClient clientForMember(ClusterMember member) {
        GrpcReplicaServer srv = this.dataServer;
        if (srv != null) {
            srv.admitPeer(member.identity());
        }
        return clients.computeIfAbsent(member.identity(), id -> {
            try {
                return new GrpcReplicaClient(member.dataAddress(), dataTls, id);
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(
                    "Failed to open dynamic gRPC replica client to " + member.name() + " (" + id + ")", e);
            }
        });
    }

    public void syncDynamicPeers(MembershipSnapshot snapshot) {
        if (snapshot == null) {
            return;
        }
        Set<NodeIdentity> remotePeers = new java.util.LinkedHashSet<>();
        for (ClusterMember m : snapshot.voters()) {
            if (!m.identity().equals(localIdentity)) {
                remotePeers.add(m.identity());
                clientForMember(m);
            }
        }
        GrpcReplicaServer srv = this.dataServer;
        if (srv != null && !remotePeers.isEmpty()) {
            srv.updateAcceptedPeers(remotePeers);
        }
    }

    public ClusterDynamicRebalanceService dynamicRebalanceService() {
        return dynamicRebalanceService;
    }

    private static MembershipSnapshot membership(ClusterProfileProperties properties) {
        List<ClusterProfileProperties.Peer> configured = properties.getPeers();
        if (configured == null || configured.size() < 3) {
            throw new IllegalArgumentException("cluster peers must declare fixed A/B/C exactly once");
        }
        if (configured.size() == 3
                && configured.stream().map(ClusterProfileProperties.Peer::getName)
                    .anyMatch(n -> n == null || n.isBlank())) {
            throw new IllegalArgumentException("cluster peers must declare fixed A/B/C exactly once");
        }
        List<ClusterMember> members = configured.stream().map(peer -> {
            InetSocketAddress control = address(peer.getControlAddress(), "control address");
            InetSocketAddress data = address(peer.getDataAddress(), "data address");
            int weight = peer.getCapacityWeight() > 0
                ? peer.getCapacityWeight()
                : ClusterMember.DEFAULT_CAPACITY_WEIGHT;
            return new ClusterMember(
                    requiredText(peer.getName(), "peer name"), NodeIdentity.parse(peer.getId()),
                    control.getHostString(), control.getPort(),
                    data.getHostString(), data.getPort(),
                    requiredText(peer.getFailureDomain(), "failure domain"),
                    weight);
        }).toList();
        return new MembershipSnapshot(
                members,
                requiredText(properties.getTopologyEpoch(), "topology epoch"),
                requiredText(properties.getPolicyEpoch(), "policy epoch"));
    }

    private static NodeIdentity localIdentity(
            ClusterProfileProperties properties, MembershipSnapshot membership) {
        String configured = requiredText(properties.getNodeId(), "node ID");
        return membership.voters().stream()
                .filter(member -> member.name().equals(configured)
                        || member.identity().toString().equals(configured))
                .map(ClusterMember::identity)
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException(
                        "node ID must match one fixed A/B/C name or UUID"));
    }

    private static InetSocketAddress address(String value, String field) {
        String configured = requiredText(value, field);
        int separator = configured.lastIndexOf(':');
        if (separator < 1 || separator == configured.length() - 1) {
            throw new IllegalArgumentException(field + " must be host:port");
        }
        int port = Integer.parseInt(configured.substring(separator + 1));
        if (port < 1 || port > 65_535) throw new IllegalArgumentException(field + " port is invalid");
        return new InetSocketAddress(configured.substring(0, separator), port);
    }

    private static void validateRoots(ClusterProfileProperties.Roots roots) {
        required(roots.getIdentity(), "identity root");
        required(roots.getRatis(), "Ratis root");
        required(roots.getObjects(), "object root");
        required(roots.getTemporary(), "temporary root");
        required(roots.getRuntime(), "runtime root");
    }

    private static Path required(Path value, String field) {
        if (value == null) throw new IllegalArgumentException(field + " is required");
        return value;
    }

    private static Path requiredFile(Path value, String field) {
        required(value, field);
        if (!Files.isRegularFile(value)) {
            throw new IllegalArgumentException(field + " must name a readable regular file");
        }
        return value;
    }

    private static String requiredText(String value, String field) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(field + " is required");
        return value;
    }

    private static java.time.Duration positive(java.time.Duration value, String field) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(field + " must be positive");
        }
        return value;
    }
}
