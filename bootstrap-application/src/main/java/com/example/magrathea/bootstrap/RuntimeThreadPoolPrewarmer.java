package com.example.magrathea.bootstrap;

import io.netty.channel.EventLoopGroup;
import io.netty.util.concurrent.EventExecutor;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import reactor.core.scheduler.Schedulers;
import reactor.netty.http.HttpResources;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Eagerly initializes Reactor Netty server/client event-loop workers and core Reactor schedulers
 * before HTTP listeners finish startup, preventing cold-start lazy thread creation during
 * steady-state load windows.
 */
@Component
public final class RuntimeThreadPoolPrewarmer implements SmartLifecycle {

    static {
        if (System.getProperty("org.apache.ratis.thirdparty.io.netty.eventLoopThreads") == null) {
            System.setProperty("org.apache.ratis.thirdparty.io.netty.eventLoopThreads", "2");
        }
    }

    private volatile boolean running;

    @Override
    public void start() {
        if (running) {
            return;
        }
        try {
            HttpResources resources = HttpResources.get();
            prewarmEventLoopGroup(resources.onServer(true));
            prewarmEventLoopGroup(resources.onClient(true));
            int processors = Math.max(1, Math.min(16, Runtime.getRuntime().availableProcessors()));
            CountDownLatch parallelLatch = new CountDownLatch(processors);
            for (int i = 0; i < processors; i++) {
                Schedulers.parallel().schedule(parallelLatch::countDown);
            }
            parallelLatch.await(2, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException ignored) {
            // Best-effort pre-warm; never block startup in non-Netty test contexts.
        }
        running = true;
    }

    private static void prewarmEventLoopGroup(EventLoopGroup group) {
        if (group == null) {
            return;
        }
        List<io.netty.util.concurrent.Future<?>> futures = new ArrayList<>();
        for (EventExecutor executor : group) {
            futures.add(executor.submit(() -> {}));
        }
        for (io.netty.util.concurrent.Future<?> future : futures) {
            try {
                future.await(1, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    @Override
    public void stop() {
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return Integer.MIN_VALUE + 50;
    }
}
