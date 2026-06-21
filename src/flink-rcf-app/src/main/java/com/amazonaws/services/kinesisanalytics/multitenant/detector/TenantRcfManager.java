/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.detector;

import com.amazonaws.services.kinesisanalytics.multitenant.model.AuditEvent;
import com.amazonaws.services.kinesisanalytics.multitenant.model.TenantRcfConfig;
import com.google.gson.Gson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

public class TenantRcfManager implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(TenantRcfManager.class);
    private static final long DEFAULT_STALE_THRESHOLD_MS = 3600_000L;
    private static final int MAX_INSTANCES_PER_TENANT = 100;

    private final Map<String, TenantRcfConfig> tenantConfigs;
    private final Map<String, Map<String, TenantRcfInstance>> tenantInstances;
    private final transient Gson gson;
    private transient Consumer<AuditEvent> auditConsumer;
    private long staleThresholdMs;

    public TenantRcfManager() {
        this.tenantConfigs = new ConcurrentHashMap<>();
        this.tenantInstances = new ConcurrentHashMap<>();
        this.gson = new Gson();
        this.staleThresholdMs = DEFAULT_STALE_THRESHOLD_MS;
    }

    public void setAuditConsumer(Consumer<AuditEvent> auditConsumer) {
        this.auditConsumer = auditConsumer;
    }

    public void setStaleThresholdMs(long staleThresholdMs) {
        this.staleThresholdMs = staleThresholdMs;
    }

    public TenantRcfConfig getOrCreateConfig(String tenantId) {
        return tenantConfigs.computeIfAbsent(tenantId, id -> {
            TenantRcfConfig config = TenantRcfConfig.createDefault(id);
            emitAudit(AuditEvent.configUpdate(id, "null", gson.toJson(config), "system"));
            return config;
        });
    }

    public TenantRcfConfig getConfig(String tenantId) {
        return tenantConfigs.get(tenantId);
    }

    public boolean updateConfig(TenantRcfConfig newConfig) {
        if (newConfig == null || newConfig.getTenantId() == null) {
            return false;
        }
        String tenantId = newConfig.getTenantId();
        TenantRcfConfig oldConfig = tenantConfigs.get(tenantId);

        if (oldConfig != null && newConfig.getConfigVersion() <= oldConfig.getConfigVersion()) {
            logger.warn("Ignoring stale config update for tenant {}: incoming version {}, current version {}",
                    tenantId, newConfig.getConfigVersion(), oldConfig.getConfigVersion());
            return false;
        }

        newConfig.setLastUpdateTimestamp(System.currentTimeMillis());
        tenantConfigs.put(tenantId, newConfig);

        Map<String, TenantRcfInstance> instances = tenantInstances.get(tenantId);
        if (instances != null) {
            for (TenantRcfInstance instance : instances.values()) {
                instance.updateConfig(newConfig);
            }
        }

        emitAudit(AuditEvent.configUpdate(
                tenantId,
                oldConfig != null ? gson.toJson(oldConfig) : "null",
                gson.toJson(newConfig),
                "dynamic-update"
        ));

        logger.info("Updated RCF config for tenant {} to version {}", tenantId, newConfig.getConfigVersion());
        return true;
    }

    public TenantRcfInstance getOrCreateInstance(String tenantId, String measureGroup) {
        TenantRcfConfig config = getOrCreateConfig(tenantId);
        if (!config.isEnabled()) {
            return null;
        }

        Map<String, TenantRcfInstance> instances = tenantInstances.computeIfAbsent(
                tenantId, k -> new ConcurrentHashMap<>()
        );

        if (instances.size() >= MAX_INSTANCES_PER_TENANT && !instances.containsKey(measureGroup)) {
            evictStaleInstances(instances);
        }

        return instances.computeIfAbsent(measureGroup, group -> {
            logger.info("Creating new RCF instance for tenant={}, group={}", tenantId, group);
            return new TenantRcfInstance(tenantId, group, config);
        });
    }

    private void evictStaleInstances(Map<String, TenantRcfInstance> instances) {
        Iterator<Map.Entry<String, TenantRcfInstance>> it = instances.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<String, TenantRcfInstance> entry = it.next();
            if (entry.getValue().isStale(staleThresholdMs)) {
                logger.info("Evicting stale RCF instance: {}", entry.getKey());
                it.remove();
            }
        }
    }

    public void evictAllStaleInstances() {
        for (Map<String, TenantRcfInstance> instances : tenantInstances.values()) {
            evictStaleInstances(instances);
        }
    }

    public int getTotalInstanceCount() {
        int count = 0;
        for (Map<String, TenantRcfInstance> instances : tenantInstances.values()) {
            count += instances.size();
        }
        return count;
    }

    public Set<String> getActiveTenantIds() {
        return tenantConfigs.keySet();
    }

    public Map<String, Object> getStatistics() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("totalTenants", tenantConfigs.size());
        stats.put("totalInstances", getTotalInstanceCount());

        Map<String, Map<String, Object>> tenantStats = new HashMap<>();
        for (Map.Entry<String, Map<String, TenantRcfInstance>> entry : tenantInstances.entrySet()) {
            Map<String, Object> tStats = new HashMap<>();
            tStats.put("instanceCount", entry.getValue().size());
            long totalPoints = 0;
            for (TenantRcfInstance inst : entry.getValue().values()) {
                totalPoints += inst.getTotalProcessedPoints();
            }
            tStats.put("totalProcessedPoints", totalPoints);
            tenantStats.put(entry.getKey(), tStats);
        }
        stats.put("tenantStats", tenantStats);
        return stats;
    }

    private void emitAudit(AuditEvent event) {
        if (auditConsumer != null) {
            try {
                auditConsumer.accept(event);
            } catch (Exception e) {
                logger.error("Failed to emit audit event", e);
            }
        }
    }
}
