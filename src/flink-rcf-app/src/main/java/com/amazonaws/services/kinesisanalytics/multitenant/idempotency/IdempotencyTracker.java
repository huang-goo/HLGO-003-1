/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.idempotency;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class IdempotencyTracker implements CheckpointedFunction, Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(IdempotencyTracker.class);
    private static final int DEFAULT_CACHE_SIZE = 100000;
    private static final long DEFAULT_TTL_MS = 3600_000L * 24;

    private final int maxCacheSize;
    private final long ttlMs;
    private final Map<String, Long> processedKeys;
    private final LinkedList<String> accessOrder;
    private transient ListState<IdempotencyEntry> checkpointedState;

    public IdempotencyTracker() {
        this(DEFAULT_CACHE_SIZE, DEFAULT_TTL_MS);
    }

    public IdempotencyTracker(int maxCacheSize, long ttlMs) {
        this.maxCacheSize = maxCacheSize;
        this.ttlMs = ttlMs;
        this.processedKeys = new ConcurrentHashMap<>();
        this.accessOrder = new LinkedList<>();
    }

    public synchronized boolean isProcessed(String idempotencyKey) {
        Long timestamp = processedKeys.get(idempotencyKey);
        if (timestamp == null) {
            return false;
        }
        if (System.currentTimeMillis() - timestamp > ttlMs) {
            processedKeys.remove(idempotencyKey);
            accessOrder.remove(idempotencyKey);
            return false;
        }
        accessOrder.remove(idempotencyKey);
        accessOrder.addLast(idempotencyKey);
        return true;
    }

    public synchronized boolean tryMarkProcessed(String idempotencyKey) {
        if (isProcessed(idempotencyKey)) {
            return false;
        }
        processedKeys.put(idempotencyKey, System.currentTimeMillis());
        accessOrder.addLast(idempotencyKey);
        evictIfNeeded();
        return true;
    }

    public synchronized void markProcessed(String idempotencyKey) {
        processedKeys.put(idempotencyKey, System.currentTimeMillis());
        if (!accessOrder.contains(idempotencyKey)) {
            accessOrder.addLast(idempotencyKey);
        } else {
            accessOrder.remove(idempotencyKey);
            accessOrder.addLast(idempotencyKey);
        }
        evictIfNeeded();
    }

    private void evictIfNeeded() {
        long now = System.currentTimeMillis();
        while (processedKeys.size() > maxCacheSize
                || (!accessOrder.isEmpty() && now - processedKeys.getOrDefault(accessOrder.peekFirst(), 0L) > ttlMs)) {
            String oldest = accessOrder.pollFirst();
            if (oldest != null) {
                processedKeys.remove(oldest);
            }
            if (processedKeys.isEmpty()) {
                break;
            }
        }
    }

    public synchronized void clear() {
        processedKeys.clear();
        accessOrder.clear();
    }

    public int size() {
        return processedKeys.size();
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        checkpointedState.clear();
        long now = System.currentTimeMillis();
        synchronized (this) {
            for (Map.Entry<String, Long> entry : processedKeys.entrySet()) {
                if (now - entry.getValue() <= ttlMs) {
                    checkpointedState.add(new IdempotencyEntry(entry.getKey(), entry.getValue()));
                }
            }
        }
        logger.debug("Snapshot idempotency state: {} entries", processedKeys.size());
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        ListStateDescriptor<IdempotencyEntry> descriptor = new ListStateDescriptor<>(
                "idempotency-keys",
                IdempotencyEntry.class
        );
        checkpointedState = context.getOperatorStateStore().getListState(descriptor);

        if (context.isRestored()) {
            long now = System.currentTimeMillis();
            synchronized (this) {
                for (IdempotencyEntry entry : checkpointedState.get()) {
                    if (now - entry.timestamp <= ttlMs) {
                        processedKeys.put(entry.key, entry.timestamp);
                        accessOrder.addLast(entry.key);
                    }
                }
            }
            logger.info("Restored idempotency state: {} entries", processedKeys.size());
        }
    }

    public static class IdempotencyEntry implements Serializable {
        private static final long serialVersionUID = 1L;
        public String key;
        public long timestamp;

        public IdempotencyEntry() {
        }

        public IdempotencyEntry(String key, long timestamp) {
            this.key = key;
            this.timestamp = timestamp;
        }
    }
}
