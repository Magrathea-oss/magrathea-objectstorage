import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.s3api.adapter.web.S3MultipartPartStore;
import org.springframework.boot.context.event.ApplicationFailedEvent;
import org.springframework.boot.context.event.ApplicationPreparedEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.context.ConfigurableApplicationContext;
import reactor.netty.DisposableServer;
import tools.jackson.databind.json.JsonMapper;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicReference;

/** Test-only observer of existing resources, not a Spring bean or an execution-policy implementation. */
public final class RuntimeResources {
    private static final JsonMapper JSON = new JsonMapper();
    private static final Set<String> LINKS = Set.of(
            "voter", "clients", "dataServer", "server", "serverRpc", "rpcServer", "servers",
            "channel", "delegate", "e", "executor", "executorService", "producer", "callbacks",
            "timer", "probeExecutor", "ioExecutor", "transportServer", "transportServers", "transportFactory",
            "protocolNegotiator", "protocolNegotiatorFactory", "negotiator", "negotiatorFactory", "sslContext", "group", "bossGroup",
            "workerGroup", "eventLoopGroup", "nameResolver", "resolver", "originalNameResolver",
            "disposableServer", "webServer", "webServerManager", "serverManager", "executorPool", "offloadExecutor",
            "offloadExecutorHolder", "scheduledExecutor", "scheduledExecutorService", "timerService",
            "clientProtocolServer", "serverProtocolServer", "adminProtocolServer", "nettyServer",
            "tracer", "listeners", "loopResources", "defaultLoops", "object", "value");
    private final Path directory;
    private final Map<String, Object> report = new LinkedHashMap<>();
    private final Map<String, Object> observed = new TreeMap<>();
    private final Map<String, ExecutorService> executors = new TreeMap<>();
    private final Map<Object, String> identities = new IdentityHashMap<>();
    private final Set<Object> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Set<String> gaps = new java.util.TreeSet<>();
    private volatile boolean sampling;
    private Thread startupSampler;
    private RatisExecutorOwnership ratisOwnership;
    private int ownershipSequence;

    private RuntimeResources(Path directory) {
        this.directory = directory;
        report.put("schema_version", 1);
        report.put("runtime_validated", false);
        report.put("native_residuals_approved", false);
        report.put("rx01_authorized", false);
        report.put("coverage", "selected-profile samples, not universal runtime acceptance");
        report.put("observer_retention", "object identities and executor handles retained; not GC/native-memory lifetime evidence");
        report.put("java_version", System.getProperty("java.version"));
        report.put("java_vendor", System.getProperty("java.vendor"));
        report.put("processors", Runtime.getRuntime().availableProcessors());
        report.put("threads_before_application", threads());
    }

    public static void main(String[] args) throws Exception {
        var observer = new RuntimeResources(Path.of(args[0]));
        Files.createDirectories(observer.directory);
        var application = MagratheaApplication.createApplication(MagratheaApplication.class);
        application.addListeners((ApplicationListener<ApplicationPreparedEvent>) event ->
                observer.startSampling(event.getApplicationContext()));
        application.addListeners((ApplicationListener<ApplicationFailedEvent>) event -> {
            synchronized (observer) {
                observer.report.put("startup_failure", failureChain(event.getException()));
            }
        });
        ConfigurableApplicationContext context;
        try {
            context = application.run(Arrays.copyOfRange(args, 1, args.length));
        } catch (RuntimeException | Error failure) {
            observer.stopSampling();
            observer.report.put("startup_succeeded", false);
            observer.report.put("run_failure", failureChain(failure));
            observer.report.put("failure_handler_returned", true);
            observer.report.put("executors_after_failure_handler", observer.executorStates());
            Thread.sleep(2000); // Observation delay, not a resource-drain guarantee or cleanup.
            observer.report.put("executors_after_observation_delay", observer.executorStates());
            observer.report.put("threads_after_failure", threads());
            observer.save("failed.json");
            return;
        }
        observer.stopSampling();
        observer.report.put("startup_succeeded", true);
        observer.capture(context, "ready");
        if (Boolean.getBoolean("rx00.ratisOwnership")) {
            observer.ratisOwnership = new RatisExecutorOwnership(context,
                    value -> observer.identities.computeIfAbsent(value, ignored -> "resource-" + observer.identities.size()));
            observer.report.put("ratis_ownership_ready", observer.ratisOwnership.snapshot());
        }
        observer.save("ready.json");
        while (!Files.exists(observer.directory.resolve("stop"))) {
            if (Files.deleteIfExists(observer.directory.resolve("sample"))) {
                observer.capture(context, "workload");
                observer.save("workload.json");
            }
            if (Files.deleteIfExists(observer.directory.resolve("ownership-sample"))) {
                if (observer.ratisOwnership == null) throw new IllegalStateException("Ownership observation not selected");
                var snapshot = observer.ratisOwnership.snapshot();
                snapshot.put("sequence", ++observer.ownershipSequence);
                observer.save("ownership-sample.json", snapshot);
            }
            Thread.sleep(50);
        }
        if (observer.ratisOwnership != null) observer.report.put("ratis_ownership_before_close", observer.ratisOwnership.snapshot());
        observer.report.put("context_close_entered", true);
        observer.save("closing.json");
        context.close();
        long closedAt = System.nanoTime();
        observer.report.put("context_close_returned", true);
        observer.report.put("executors_at_context_close", observer.executorStates());
        observer.ownershipAfterClose("at_context_close", closedAt);
        Thread.sleep(2000);
        observer.report.put("executors_after_observation_delay", observer.executorStates());
        observer.report.put("threads_after_context_close", threads());
        observer.ownershipAfterClose("after_2s", closedAt);
        if (observer.ratisOwnership != null) {
            Thread.sleep(8000);
            observer.ownershipAfterClose("after_10s", closedAt);
        }
        observer.save("closed.json");
    }

    private void startSampling(ConfigurableApplicationContext context) {
        sampling = true;
        startupSampler = Thread.ofPlatform().name("rx00-resource-observer").daemon(true).start(() -> {
            while (sampling) {
                try {
                    try {
                        capture(context, "startup");
                    } catch (RuntimeException failure) {
                        synchronized (this) {
                            report.put("startup_observation_gap", failure.getClass().getName());
                        }
                    }
                    Thread.sleep(50);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        });
    }

    private void stopSampling() throws InterruptedException {
        sampling = false;
        if (startupSampler != null) startupSampler.join();
    }

    private synchronized void capture(ConfigurableApplicationContext context, String phase) {
        var beans = new TreeMap<String, String>();
        seen.clear();
        observed.clear();
        gaps.clear();
        var factory = context.getBeanFactory();
        // No getBean calls, suppliers, resource factories or manually initialized global schedulers.
        for (String name : factory.getSingletonNames()) {
            Object value = factory.getSingleton(name);
            if (value == null) continue;
            beans.put(name, value.getClass().getName());
            if (value.getClass().getName().startsWith("com.example.magrathea.")
                    || value instanceof ExecutorService) walk("bean/" + name, value, 0);
        }
        walk("context", context, 0);
        report.put("active_profiles", List.of(context.getEnvironment().getActiveProfiles()));
        report.put("default_profiles", List.of(context.getEnvironment().getDefaultProfiles()));
        // Keep the largest startup view: the factory may already be empty after failed refresh cleanup.
        if (!phase.equals("startup") || beans.size() >= ((Number) report.getOrDefault("startup_bean_count", 0)).intValue()) {
            report.put("beans_" + phase, beans);
            report.put("resources_" + phase, new TreeMap<>(observed));
            report.put("observation_gaps_" + phase, List.copyOf(gaps));
            if (phase.equals("startup")) report.put("startup_bean_count", beans.size());
        }
        report.put("executors_" + phase, executorStates());
        if (!phase.equals("startup")) {
            report.put("threads_" + phase, threads());
            report.put("multipart_store_" + phase, multipartStore(context));
            if (ratisOwnership != null) report.put("ratis_ownership_" + phase, ratisOwnership.snapshot());
        }
        var loggerFactory = org.slf4j.LoggerFactory.getILoggerFactory();
        report.put("logger_factory", loggerFactory.getClass().getName());
        var appenders = new ArrayList<String>();
        if (loggerFactory instanceof ch.qos.logback.classic.LoggerContext logback) {
            logback.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME).iteratorForAppenders()
                    .forEachRemaining(appender -> appenders.add(appender.getClass().getName()));
        }
        report.put("root_appenders", appenders);
    }

    private static Map<String, Object> multipartStore(ConfigurableApplicationContext context) {
        var factory = context.getBeanFactory();
        var names = List.of(factory.getBeanNamesForType(S3MultipartPartStore.class, false, false));
        var result = new LinkedHashMap<String, Object>();
        result.put("candidate_names", names);
        if (names.size() == 1) {
            String name = names.getFirst();
            Object store = factory.getSingleton(name);
            result.put("class", store.getClass().getName());
            result.put("aliases", List.of(factory.getAliases(name)));
            result.put("primary", factory.getBeanDefinition(name).isPrimary());
            result.put("second_cluster_definition", factory.containsBeanDefinition("clusterS3MultipartPartStore"));
            result.put("handler_shares_instance", store == partStoreField(factory.getSingleton("s3MultipartHandler")));
            if (List.of(context.getEnvironment().getActiveProfiles()).contains("cluster")) {
                result.put("expiry_shares_instance", store == partStoreField(factory.getSingleton("clusterMultipartExpiryProvider")));
            }
        }
        return result;
    }

    private static Object partStoreField(Object bean) {
        if (bean == null) throw new IllegalStateException("multipart consumer singleton missing");
        try {
            Field field = bean.getClass().getDeclaredField("partStore");
            if (!field.trySetAccessible()) throw new IllegalStateException("multipart consumer field inaccessible");
            return field.get(bean);
        } catch (ReflectiveOperationException failure) {
            throw new IllegalStateException("multipart consumer field missing", failure);
        }
    }

    private void walk(String path, Object value, int depth) {
        if (value == null) return;
        if (depth > 16 || seen.size() >= 2048 || identities.size() >= 4096) {
            gaps.add("traversal-limit:" + path);
            return;
        }
        String type = value.getClass().getName();
        String id = identities.computeIfAbsent(value, ignored -> "resource-" + identities.size());
        if (value instanceof ExecutorService executor) executors.putIfAbsent(id, executor);
        if (sslContextType(value.getClass())) {
            observed.put(path, Map.of("class", type, "identity", id, "resource_kind", "tls-context"));
        } else if (value instanceof ExecutorService || type.contains("NameResolver")
                || type.contains("ChannelFactory") || type.contains("EventLoopGroup") || type.contains("Tracer")) {
            observed.put(path, Map.of("class", type, "identity", id));
        }
        if (!seen.add(value)) return;
        if (value instanceof DisposableServer server) {
            observed.put(path + "/channel", Map.of("class", server.channel().getClass().getName(), "identity", id));
            walk(path + "/httpLoops", server.channel().eventLoop().parent(), depth + 1);
        }
        if (value instanceof AtomicReference<?> reference) {
            walk(path + "/value", reference.get(), depth + 1);
            return;
        }
        if (value instanceof Map<?, ?> map) {
            walkItems(path, map.values(), depth, 16);
            return;
        }
        if (value instanceof Collection<?> items) {
            walkItems(path, items, depth, 16);
            return;
        }
        if (type.contains("EventLoopGroup") && value instanceof Iterable<?> children) {
            walkItems(path, children, depth, 64);
        }
        if (!(type.startsWith("com.example.magrathea.") || type.startsWith("io.grpc.")
                || type.startsWith("org.apache.ratis.") || type.startsWith("reactor.netty.")
                || type.startsWith("org.springframework.boot.")
                || type.startsWith("java.util.concurrent.Executors$"))) return;
        for (Class<?> owner = value.getClass(); owner != null; owner = owner.getSuperclass()) {
            for (Field field : owner.getDeclaredFields()) {
                if (Modifier.isStatic(field.getModifiers())
                        || !(LINKS.contains(field.getName()) || Executor.class.isAssignableFrom(field.getType())
                             || sslContextType(field.getType()))) continue;
                try {
                    if (field.trySetAccessible()) walk(path + "/" + field.getName(), field.get(value), depth + 1);
                    else gaps.add("unreadable:" + path + "/" + field.getName());
                } catch (ReflectiveOperationException | RuntimeException failure) {
                    gaps.add("unreadable:" + path + "/" + field.getName() + ":" + failure.getClass().getName());
                }
            }
        }
    }

    private static boolean sslContextType(Class<?> type) {
        for (Class<?> owner = type; owner != null; owner = owner.getSuperclass()) {
            String name = owner.getName();
            if (name.equals("io.netty.handler.ssl.SslContext")
                    || name.equals("io.grpc.netty.shaded.io.netty.handler.ssl.SslContext")
                    || name.equals("org.apache.ratis.thirdparty.io.netty.handler.ssl.SslContext")) return true;
        }
        return false;
    }

    private void walkItems(String path, Iterable<?> values, int depth, int limit) {
        int index = 0;
        for (Object value : values) {
            if (index == limit) { gaps.add("item-limit:" + path); break; }
            walk(path + "/item-" + index++, value, depth + 1);
        }
    }

    private Map<String, Object> executorStates() {
        var result = new TreeMap<String, Object>();
        executors.forEach((id, executor) -> {
            var state = new LinkedHashMap<String, Object>();
            state.put("class", executor.getClass().getName());
            state.put("shutdown", executor.isShutdown());
            state.put("terminated", executor.isTerminated());
            if (executor instanceof ThreadPoolExecutor pool) {
                state.put("core_workers", pool.getCorePoolSize());
                state.put("maximum_workers", pool.getMaximumPoolSize());
                state.put("active_sample", pool.getActiveCount());
                state.put("queued_sample", pool.getQueue().size());
                state.put("queue_class", pool.getQueue().getClass().getName());
                state.put("remaining_queue_capacity_sample", pool.getQueue().remainingCapacity());
                state.put("rejection_handler", pool.getRejectedExecutionHandler().getClass().getName());
            }
            result.put(id, state);
        });
        return result;
    }

    private static List<Map<String, Object>> threads() {
        return Thread.getAllStackTraces().entrySet().stream()
                .sorted(Map.Entry.comparingByKey(java.util.Comparator.comparingLong(Thread::threadId)))
                .map(entry -> {
                    var row = new LinkedHashMap<String, Object>();
                    row.put("id", entry.getKey().threadId());
                    row.put("name", entry.getKey().getName());
                    row.put("daemon", entry.getKey().isDaemon());
                    row.put("state", entry.getKey().getState().name());
                    row.put("stack", Arrays.stream(entry.getValue()).limit(12).map(Object::toString).toList());
                    return (Map<String, Object>) row;
                }).toList();
    }

    private static List<String> failureChain(Throwable failure) {
        var chain = new ArrayList<String>();
        for (Throwable current = failure; current != null && chain.size() < 16; current = current.getCause()) {
            chain.add(current.getClass().getName()); // Never export configuration or secret values.
        }
        return chain;
    }

    private void ownershipAfterClose(String phase, long closedAt) {
        if (ratisOwnership == null) return;
        var snapshot = ratisOwnership.snapshot();
        snapshot.put("elapsed_after_context_close_ms", (System.nanoTime() - closedAt) / 1_000_000L);
        report.put("ratis_ownership_" + phase, snapshot);
    }

    private void save(String name) throws Exception { save(name, report); }

    private void save(String name, Object value) throws Exception {
        Path temporary = directory.resolve(name + ".tmp");
        JSON.writeValue(temporary.toFile(), value);
        Files.move(temporary, directory.resolve(name), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }
}
