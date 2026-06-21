/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.rateLimit;

import com.amazonaws.services.kinesisanalytics.multitenant.model.AuditEvent;
import com.amazonaws.services.kinesisanalytics.multitenant.model.TenantEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

public class MultiTenantRateLimiter implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(MultiTenantRateLimiter.class);
    private static final long DEFAULT_WINDOW_MS = 60_000L;

    private final Map<String, TenantRateLimitConfig> configs;
    private final Map<String, TokenBucket> perSecondBuckets;
    private final Map<String, TokenBucket> perMinuteBuckets;
    private final Map<String, AtomicLong> tenantProcessedCount;
    private final Map<String, AtomicLong> tenantThrottledCount;
    private final WeightedFairScheduler fairScheduler;
    private transient Consumer<AuditEvent> auditConsumer;
    private long windowStartTimestamp;

    public MultiTenantRateLimiter() {
        this.configs = new ConcurrentHashMap<>();
        this.perSecondBuckets = new ConcurrentHashMap<>();
        this.perMinuteBuckets = new ConcurrentHashMap<>();
        this.tenantProcessedCount = new ConcurrentHashMap<>();
        this.tenantThrottledCount = new ConcurrentHashMap<>();
        this.fairScheduler = new WeightedFairScheduler();
        this.windowStartTimestamp = System.currentTimeMillis();
    }

    public void setAuditConsumer(Consumer<AuditEvent> auditConsumer) {
        this.auditConsumer = auditConsumer;
    }

    public void registerTenant(TenantRateLimitConfig config) {
        configs.put(config.getTenantId(), config);
        perSecondBuckets.put(config.getTenantId(), new TokenBucket(
                config.getBurstCapacity(),
                config.getMaxEventsPerSecond(),
                1000L
        ));
        perMinuteBuckets.put(config.getTenantId(), new TokenBucket(
                config.getMaxEventsPerMinute() * 2,
                config.getMaxEventsPerMinute(),
                60_000L
        ));
        tenantProcessedCount.computeIfAbsent(config.getTenantId(), k -> new AtomicLong(0));
        tenantThrottledCount.computeIfAbsent(config.getTenantId(), k -> new AtomicLong(0));
        fairScheduler.addTenant(config.getTenantId(), config.getWeight());
        logger.info("Registered tenant {} for rate limiting", config.getTenantId());
    }

    public void updateRateLimitConfig(TenantRateLimitConfig newConfig) {
        String tenantId = newConfig.getTenantId();
        configs.put(tenantId, newConfig);
        perSecondBuckets.put(tenantId, new TokenBucket(
                newConfig.getBurstCapacity(),
                newConfig.getMaxEventsPerSecond(),
                1000L
        ));
        perMinuteBuckets.put(tenantId, new TokenBucket(
                newConfig.getMaxEventsPerMinute() * 2,
                newConfig.getMaxEventsPerMinute(),
                60_000L
        ));
        fairScheduler.updateWeight(tenantId, newConfig.getWeight());
        logger.info("Updated rate limit config for tenant {}", tenantId);
    }

    public RateLimitDecision checkAndAcquire(TenantEvent event) {
        String tenantId = event.getTenantId();
        TenantRateLimitConfig config = configs.get(tenantId);

        if (config == null) {
            registerTenant(TenantRateLimitConfig.createDefault(tenantId));
            config = configs.get(tenantId);
        }

        if (!config.isRateLimitEnabled()) {
            tenantProcessedCount.get(tenantId).incrementAndGet();
            return RateLimitDecision.allowed();
        }

        TokenBucket perSecond = perSecondBuckets.get(tenantId);
        TokenBucket perMinute = perMinuteBuckets.get(tenantId);

        if (perSecond.tryAcquire() && perMinute.tryAcquire()) {
            tenantProcessedCount.get(tenantId).incrementAndGet();
            return RateLimitDecision.allowed();
        }

        tenantThrottledCount.get(tenantId).incrementAndGet();
        emitAudit(AuditEvent.rateLimit(
                tenantId,
                tenantProcessedCount.get(tenantId).get(),
                config.getMaxEventsPerSecond()
        ));

        return RateLimitDecision.throttled(
                "Rate limit exceeded. Per-second: " + perSecond.getAvailableTokens() +
                        ", Per-minute: " + perMinute.getAvailableTokens()
        );
    }

    public String pickNextTenantFair() {
        return fairScheduler.pickNext();
    }

    public List<String> getFairOrder(List<String> tenantIds) {
        return fairScheduler.orderTenants(tenantIds);
    }

    public void resetWindowIfNeeded() {
        long now = System.currentTimeMillis();
        if (now - windowStartTimestamp >= DEFAULT_WINDOW_MS) {
            tenantProcessedCount.clear();
            tenantThrottledCount.clear();
            windowStartTimestamp = now;
        }
    }

    public Map<String, Object> getStatistics() {
        Map<String, Object> stats = new HashMap<>();
        Map<String, Map<String, Object>> tenantStats = new HashMap<>();

        for (String tenantId : configs.keySet()) {
            Map<String, Object> tStats = new HashMap<>();
            tStats.put("processedInWindow", tenantProcessedCount.getOrDefault(tenantId, new AtomicLong(0)).get());
            tStats.put("throttledInWindow", tenantThrottledCount.getOrDefault(tenantId, new AtomicLong(0)).get());
            TokenBucket ps = perSecondBuckets.get(tenantId);
            TokenBucket pm = perMinuteBuckets.get(tenantId);
            if (ps != null) {
                tStats.put("availablePerSecond", ps.getAvailableTokens());
                tStats.put("throttleRate", ps.getThrottleRate());
            }
            if (pm != null) {
                tStats.put("availablePerMinute", pm.getAvailableTokens());
            }
            tenantStats.put(tenantId, tStats);
        }
        stats.put("tenantStats", tenantStats);
        stats.put("totalTenants", configs.size());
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

    public static class RateLimitDecision implements Serializable {
        private static final long serialVersionUID = 1L;

        private final boolean allowed;
        private final String reason;

        private RateLimitDecision(boolean allowed, String reason) {
            this.allowed = allowed;
            this.reason = reason;
        }

        public static RateLimitDecision allowed() {
            return new RateLimitDecision(true, null);
        }

        public static RateLimitDecision throttled(String reason) {
            return new RateLimitDecision(false, reason);
        }

        public boolean isAllowed() {
            return allowed;
        }

        public String getReason() {
            return reason;
        }
    }
}
