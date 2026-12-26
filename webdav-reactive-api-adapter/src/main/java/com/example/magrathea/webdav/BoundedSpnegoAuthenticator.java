package com.example.magrathea.webdav;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.beans.factory.DisposableBean;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import works.magrathea.security.identity.AuthenticatedIdentity;
import works.magrathea.security.identity.CallerType;
import works.magrathea.security.identity.IdentityProvenance;
import works.magrathea.security.identity.PrincipalId;
import works.magrathea.security.ports.BoundedExecutionStats;

/**
 * Reactive, non-Servlet SPNEGO/Kerberos authenticator (G10, ADR 0123).
 *
 * <p>Offloads blocking Kerberos/GSS-API token verification onto a dedicated bounded
 * {@link ThreadPoolExecutor} ({@code magrathea-spnego-verify-*}) with strict concurrency,
 * bounded queue capacity, timeout enforcement, fail-closed rejection on saturation, and
 * deterministic disposal on shutdown so Reactor Netty event loops are never blocked.</p>
 */
public final class BoundedSpnegoAuthenticator implements DisposableBean, AutoCloseable {

    public static final String THREAD_PREFIX = "magrathea-spnego-verify-";

    private final SpnegoTokenVerifier verifier;
    private final int maxConcurrency;
    private final int maxQueueCapacity;
    private final Duration timeout;
    private final Clock clock;
    private final ThreadPoolExecutor executor;
    private final Scheduler scheduler;
    private final AtomicLong completedTasks = new AtomicLong();
    private final AtomicLong rejectedTasks = new AtomicLong();
    private final AtomicBoolean disposed = new AtomicBoolean();

    public BoundedSpnegoAuthenticator(
            SpnegoTokenVerifier verifier,
            int maxConcurrency,
            int maxQueueCapacity,
            Duration timeout,
            Clock clock) {
        this.verifier = Objects.requireNonNull(verifier, "verifier must not be null");
        if (maxConcurrency <= 0) {
            throw new IllegalArgumentException("maxConcurrency must be > 0");
        }
        if (maxQueueCapacity < 0) {
            throw new IllegalArgumentException("maxQueueCapacity must be >= 0");
        }
        this.maxConcurrency = maxConcurrency;
        this.maxQueueCapacity = maxQueueCapacity;
        this.timeout = Objects.requireNonNull(timeout, "timeout must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");

        AtomicInteger threadSequence = new AtomicInteger(1);
        ThreadFactory threadFactory = runnable -> {
            Thread thread = new Thread(runnable, THREAD_PREFIX + threadSequence.getAndIncrement());
            thread.setDaemon(true);
            return thread;
        };
        this.executor = new ThreadPoolExecutor(
                maxConcurrency,
                maxConcurrency,
                30L,
                TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(Math.max(1, maxQueueCapacity)),
                threadFactory,
                new ThreadPoolExecutor.AbortPolicy());
        this.executor.allowCoreThreadTimeOut(true);
        this.scheduler = Schedulers.fromExecutorService(this.executor, THREAD_PREFIX + "pool");
    }

    public Mono<SpnegoAuthOutcome> authenticateNegotiateHeader(String authorizationHeader) {
        if (disposed.get()) {
            rejectedTasks.incrementAndGet();
            return Mono.just(SpnegoAuthOutcome.overloaded("SPNEGO_AUTHENTICATOR_DISPOSED"));
        }
        if (authorizationHeader == null || authorizationHeader.length() <= "Negotiate ".length()) {
            return Mono.just(SpnegoAuthOutcome.rejected("MISSING_SPNEGO_TOKEN"));
        }
        String base64Token = authorizationHeader.substring("Negotiate ".length()).trim();
        final byte[] decodedToken;
        try {
            decodedToken = Base64.getDecoder().decode(base64Token);
        } catch (IllegalArgumentException ex) {
            return Mono.just(SpnegoAuthOutcome.rejected("MALFORMED_SPNEGO_BASE64"));
        }

        // Enforce exact bounded admission before scheduling onto the worker pool.
        if (executor.getActiveCount() >= maxConcurrency && executor.getQueue().size() >= maxQueueCapacity) {
            rejectedTasks.incrementAndGet();
            return Mono.just(SpnegoAuthOutcome.overloaded("SPNEGO_QUEUE_SATURATED"));
        }

        return Mono.fromCallable(() -> {
                    String executionThread = Thread.currentThread().getName();
                    try {
                        SpnegoTokenVerifier.SpnegoVerificationResult result = verifier.verify(decodedToken);
                        if (!result.authenticated() || result.principalName() == null || result.principalName().isBlank()) {
                            return SpnegoAuthOutcome.rejected(
                                    result.failureReason() == null ? "SPNEGO_REJECTED" : result.failureReason());
                        }
                        Instant now = clock.instant();
                        AuthenticatedIdentity identity = new AuthenticatedIdentity(
                                new PrincipalId(result.principalName()),
                                CallerType.HUMAN,
                                IdentityProvenance.LOCAL,
                                Optional.empty(),
                                Optional.empty(),
                                Optional.of(result.principalName()),
                                now,
                                Map.of(
                                        "auth.mechanism", "spnego",
                                        "s3.principal", result.principalName(),
                                        "spnego.worker.thread", executionThread));
                        String encodedResponse = result.responseToken().length == 0
                                ? null
                                : Base64.getEncoder().encodeToString(result.responseToken());
                        return SpnegoAuthOutcome.accepted(identity, encodedResponse, executionThread);
                    } finally {
                        completedTasks.incrementAndGet();
                    }
                })
                .subscribeOn(scheduler)
                .timeout(timeout)
                .onErrorResume(RejectedExecutionException.class, ex -> {
                    rejectedTasks.incrementAndGet();
                    return Mono.just(SpnegoAuthOutcome.overloaded("SPNEGO_EXECUTOR_REJECTED"));
                })
                .onErrorResume(TimeoutException.class, ex -> {
                    rejectedTasks.incrementAndGet();
                    return Mono.just(SpnegoAuthOutcome.overloaded("SPNEGO_TIMEOUT"));
                });
    }

    public BoundedExecutionStats stats() {
        return new BoundedExecutionStats(
                executor.getActiveCount(),
                executor.getQueue().size(),
                completedTasks.get(),
                rejectedTasks.get(),
                maxConcurrency,
                maxQueueCapacity,
                disposed.get());
    }

    @Override
    public void destroy() {
        close();
    }

    @Override
    public void close() {
        if (disposed.compareAndSet(false, true)) {
            scheduler.dispose();
            executor.shutdownNow();
        }
    }

    public enum Status {
        ACCEPTED,
        REJECTED,
        OVERLOADED
    }

    public record SpnegoAuthOutcome(
            Status status,
            AuthenticatedIdentity identity,
            String negotiateResponseToken,
            String workerThreadName,
            String reason) {

        static SpnegoAuthOutcome accepted(
                AuthenticatedIdentity identity,
                String negotiateResponseToken,
                String workerThreadName) {
            return new SpnegoAuthOutcome(Status.ACCEPTED, identity, negotiateResponseToken, workerThreadName, null);
        }

        static SpnegoAuthOutcome rejected(String reason) {
            return new SpnegoAuthOutcome(Status.REJECTED, null, null, null, reason);
        }

        static SpnegoAuthOutcome overloaded(String reason) {
            return new SpnegoAuthOutcome(Status.OVERLOADED, null, null, null, reason);
        }
    }
}
