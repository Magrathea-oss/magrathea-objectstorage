package com.example.magrathea.bootstrap;

import java.lang.management.BufferPoolMXBean;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;
import java.lang.management.ThreadMXBean;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Bounded, constant-time, sanitized JVM heap, non-heap, direct/mapped NIO buffer pool, GC, and
 * thread observation for {@code SB-27} operational telemetry.
 *
 * <p>Reads standard JDK MXBeans without triggering garbage collection, heap dumps, thread dumps,
 * or allocation of unbounded structures, and never exposes environment variables, system
 * properties, filesystem paths, credentials, bucket names, or object keys.</p>
 */
public final class JvmRuntimeTelemetrySnapshot {

    private JvmRuntimeTelemetrySnapshot() {
    }

    public static Map<String, Object> capture() {
        MemoryMXBean memoryBean = ManagementFactory.getMemoryMXBean();
        MemoryUsage heap = memoryBean.getHeapMemoryUsage();
        MemoryUsage nonHeap = memoryBean.getNonHeapMemoryUsage();
        ThreadMXBean threadBean = ManagementFactory.getThreadMXBean();
        List<BufferPoolMXBean> bufferPools =
                ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class);
        List<GarbageCollectorMXBean> collectors =
                ManagementFactory.getGarbageCollectorMXBeans();

        long directCount = 0L;
        long directUsedBytes = 0L;
        long directCapacityBytes = 0L;
        long mappedCount = 0L;
        long mappedUsedBytes = 0L;
        long mappedCapacityBytes = 0L;
        for (BufferPoolMXBean pool : bufferPools) {
            String name = pool.getName();
            if ("direct".equalsIgnoreCase(name)) {
                directCount = Math.max(0L, pool.getCount());
                directUsedBytes = Math.max(0L, pool.getMemoryUsed());
                directCapacityBytes = Math.max(0L, pool.getTotalCapacity());
            } else if ("mapped".equalsIgnoreCase(name)) {
                mappedCount = Math.max(0L, pool.getCount());
                mappedUsedBytes = Math.max(0L, pool.getMemoryUsed());
                mappedCapacityBytes = Math.max(0L, pool.getTotalCapacity());
            }
        }

        long totalGcCount = 0L;
        long totalGcMillis = 0L;
        Map<String, Object> collectorSummaries = new LinkedHashMap<>();
        int recordedCollectors = 0;
        for (GarbageCollectorMXBean gc : collectors) {
            long count = Math.max(0L, gc.getCollectionCount());
            long timeMillis = Math.max(0L, gc.getCollectionTime());
            totalGcCount += count;
            totalGcMillis += timeMillis;
            if (recordedCollectors < 8 && gc.getName() != null && !gc.getName().isBlank()) {
                collectorSummaries.put(gc.getName(), Map.of(
                        "collectionCount", count,
                        "collectionTimeMillis", timeMillis));
                recordedCollectors++;
            }
        }

        long heapInit = Math.max(0L, heap.getInit());
        long heapUsed = Math.max(0L, heap.getUsed());
        long heapCommitted = Math.max(0L, heap.getCommitted());
        long heapMax = heap.getMax();
        long nonHeapUsed = Math.max(0L, nonHeap.getUsed());
        long nonHeapCommitted = Math.max(0L, nonHeap.getCommitted());
        long nonHeapMax = nonHeap.getMax();

        Map<String, Object> snapshot = new LinkedHashMap<>();
        snapshot.put("availableProcessors", Runtime.getRuntime().availableProcessors());
        snapshot.put("heapInitBytes", heapInit);
        snapshot.put("heapUsedBytes", heapUsed);
        snapshot.put("heapCommittedBytes", heapCommitted);
        snapshot.put("heapMaxBytes", heapMax);
        snapshot.put("nonHeapUsedBytes", nonHeapUsed);
        snapshot.put("nonHeapCommittedBytes", nonHeapCommitted);
        snapshot.put("nonHeapMaxBytes", nonHeapMax);
        snapshot.put("directBufferCount", directCount);
        snapshot.put("directBufferUsedBytes", directUsedBytes);
        snapshot.put("directBufferTotalCapacityBytes", directCapacityBytes);
        snapshot.put("mappedBufferCount", mappedCount);
        snapshot.put("mappedBufferUsedBytes", mappedUsedBytes);
        snapshot.put("mappedBufferTotalCapacityBytes", mappedCapacityBytes);
        snapshot.put("totalJvmNativeAndHeapUsedBytes",
                heapUsed + nonHeapUsed + directUsedBytes + mappedUsedBytes);
        snapshot.put("liveThreadCount", threadBean.getThreadCount());
        snapshot.put("daemonThreadCount", threadBean.getDaemonThreadCount());
        snapshot.put("peakThreadCount", threadBean.getPeakThreadCount());
        snapshot.put("gcCollectionCount", totalGcCount);
        snapshot.put("gcCollectionTimeMillis", totalGcMillis);
        snapshot.put("collectors", Collections.unmodifiableMap(collectorSummaries));
        return Collections.unmodifiableMap(snapshot);
    }
}
