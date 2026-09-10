import org.springframework.context.ConfigurableApplicationContext;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.function.Function;

/** Read-only, version-specific REQ-RX-014 observer; never borrows/releases or shuts down a pool. */
public final class RatisExecutorOwnership {
    private record Binding(String role, int port, Object server, Object transport, Object negotiator) {}
    private final List<Binding> bindings = new ArrayList<>();
    private final Function<Object, String> identity;
    private ExecutorService executor;
    private Object resource;
    private Object holder;
    private String initializationFailure;

    public RatisExecutorOwnership(ConfigurableApplicationContext context, Function<Object, String> identity) {
        this.identity = identity;
        try {
            Object runtime = context.getBeanFactory().getSingleton("clusterNodeRuntime");
            Object rpc = field(field(field(runtime, "voter"), "server"), "serverRpc");
            Map<?, ?> servers = (Map<?, ?>) field(rpc, "servers");
            if (servers.size() != 3) throw new IllegalStateException("Expected fixed three Ratis service bindings");
            var ordered = new TreeMap<String, Object>();
            servers.forEach((role, server) -> ordered.put((String) role, server));
            for (var entry : ordered.entrySet()) {
                Object server = entry.getValue();
                Object callback;
                synchronized (field(server, "lock")) { callback = field(server, "executor"); }
                if (executor == null) {
                    executor = (ExecutorService) callback;
                    resource = field(field(server, "executorPool"), "resource");
                }
                if (callback != executor) throw new IllegalStateException("Ratis callback pools are not shared");
                Object transport = field(server, "transportServer");
                int port = (Integer) server.getClass().getMethod("getPort").invoke(server);
                bindings.add(new Binding(entry.getKey(), port, server, transport, field(transport, "protocolNegotiator")));
            }
            // Servers have already borrowed the selected resource; do not initialize or query a resource factory.
            Class<?> type = Class.forName("org.apache.ratis.thirdparty.io.grpc.internal.SharedResourceHolder",
                    false, executor.getClass().getClassLoader() == null ? getClass().getClassLoader() : executor.getClass().getClassLoader());
            Field singleton = type.getDeclaredField("holder");
            if (!singleton.trySetAccessible()) throw new IllegalAccessException("Ratis holder inaccessible");
            holder = singleton.get(null);
        } catch (ReflectiveOperationException | RuntimeException failure) {
            initializationFailure = failure.getClass().getName();
        }
    }

    public Map<String, Object> snapshot() {
        var result = new LinkedHashMap<String, Object>();
        result.put("available", false);
        result.put("observer_actions", "read-only; no pool get/return, shutdown or GC");
        result.put("consistency", "individual server locks then holder lock, never nested; not an atomic global snapshot");
        if (initializationFailure != null) {
            result.put("error_type", initializationFailure);
            return result;
        }
        try {
            var servers = new ArrayList<Map<String, Object>>();
            int transports = 0;
            for (Binding binding : bindings) {
                var server = new LinkedHashMap<String, Object>();
                server.put("role", binding.role());
                server.put("port", binding.port());
                server.put("identity", identity.apply(binding.server()));
                // Server termination returns its pool reference while holding this lock. Never hold the holder lock here.
                synchronized (field(binding.server(), "lock")) {
                    Object callback = field(binding.server(), "executor");
                    server.put("callback_present", callback != null);
                    server.put("callback_matches_executor", callback == executor);
                    server.put("shutdown", field(binding.server(), "shutdown"));
                    server.put("terminated", field(binding.server(), "terminated"));
                    int count = ((Collection<?>) field(binding.server(), "transports")).size();
                    server.put("transport_count", count);
                    transports += count;
                }
                server.put("callback_pool_matches_resource", resource == field(field(binding.server(), "executorPool"), "resource"));
                server.put("negotiator_matches_executor", executor == field(binding.negotiator(), "val$executor"));
                server.put("tls_pool_matches_resource", resource == field(field(binding.negotiator(), "val$executorPool"), "resource"));
                server.put("netty_terminated", field(binding.transport(), "terminated"));
                servers.add(server);
            }
            result.put("servers", servers);
            result.put("transport_count", transports);
            result.put("executor_identity", identity.apply(executor));
            result.put("resource_class", resource.getClass().getName());
            // Reading the existing map does not invoke SharedResourceHolder.get/release or ObjectPool.getObject/returnObject.
            synchronized (holder) {
                Map<?, ?> instances = (Map<?, ?>) field(holder, "instances");
                Object instance = instances.get(resource);
                result.put("holder_entry_present", instance != null);
                if (instance == null) {
                    result.put("reference_count", 0); // Observed absence, not an unknown or a resource budget.
                    result.put("destroy_task_scheduled", false);
                } else {
                    if (field(instance, "payload") != executor) throw new IllegalStateException("Holder payload identity changed");
                    result.put("reference_count", field(instance, "refcount"));
                    Future<?> destruction = (Future<?>) field(instance, "destroyTask");
                    result.put("destroy_task_scheduled", destruction != null && !destruction.isDone());
                }
            }
            var state = new LinkedHashMap<String, Object>();
            state.put("class", executor.getClass().getName());
            state.put("shutdown", executor.isShutdown());
            state.put("terminated", executor.isTerminated());
            if (executor instanceof ThreadPoolExecutor pool) {
                state.put("active", pool.getActiveCount());
                state.put("queued", pool.getQueue().size());
                state.put("core_workers", pool.getCorePoolSize());
                state.put("maximum_workers", pool.getMaximumPoolSize());
                state.put("queue_class", pool.getQueue().getClass().getName());
            }
            result.put("executor", state);
            result.put("available", true);
        } catch (ReflectiveOperationException | RuntimeException failure) {
            result.put("error_type", failure.getClass().getName());
        }
        return result;
    }

    private static Object field(Object target, String name) throws ReflectiveOperationException {
        if (target == null) throw new IllegalStateException("Missing Ratis owner");
        for (Class<?> type = target.getClass(); type != null; type = type.getSuperclass()) {
            try {
                Field field = type.getDeclaredField(name);
                if (!field.trySetAccessible()) throw new IllegalAccessException("Ratis field inaccessible");
                return field.get(target);
            } catch (NoSuchFieldException ignored) {
                // Inherited field lookup; absence after the full hierarchy fails the observation.
            }
        }
        throw new NoSuchFieldException(name);
    }
}
