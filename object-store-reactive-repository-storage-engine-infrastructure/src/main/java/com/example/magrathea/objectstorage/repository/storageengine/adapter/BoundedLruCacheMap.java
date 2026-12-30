package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import java.util.AbstractMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Thread-safe bounded LRU cache implementing {@link Map} with intrinsic monitor synchronization
 * (no {@code ReentrantLock}), keeping hot-path metadata lookups in {@code O(1)} RAM regardless of
 * total bucket cardinality.
 */
final class BoundedLruCacheMap<K, V> extends AbstractMap<K, V> {

    private final Object monitor = new Object();
    private final LinkedHashMap<K, V> delegate;

    BoundedLruCacheMap(int maxEntries) {
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("maxEntries must be positive");
        }
        this.delegate = new LinkedHashMap<>(Math.min(maxEntries, 1024), 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<K, V> eldest) {
                return size() > maxEntries;
            }
        };
    }

    @Override
    public V get(Object key) {
        synchronized (monitor) {
            return delegate.get(key);
        }
    }

    @Override
    public boolean containsKey(Object key) {
        synchronized (monitor) {
            return delegate.containsKey(key);
        }
    }

    @Override
    public V put(K key, V value) {
        synchronized (monitor) {
            return delegate.put(key, value);
        }
    }

    @Override
    public void putAll(Map<? extends K, ? extends V> m) {
        synchronized (monitor) {
            delegate.putAll(m);
        }
    }

    @Override
    public V remove(Object key) {
        synchronized (monitor) {
            return delegate.remove(key);
        }
    }

    @Override
    public boolean remove(Object key, Object value) {
        synchronized (monitor) {
            if (delegate.containsKey(key) && Objects.equals(delegate.get(key), value)) {
                delegate.remove(key);
                return true;
            }
            return false;
        }
    }

    @Override
    public void clear() {
        synchronized (monitor) {
            delegate.clear();
        }
    }

    @Override
    public int size() {
        synchronized (monitor) {
            return delegate.size();
        }
    }

    @Override
    public Set<Entry<K, V>> entrySet() {
        synchronized (monitor) {
            return Set.copyOf(delegate.entrySet());
        }
    }
}
