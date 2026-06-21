/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.rateLimit;

import java.io.Serializable;

public class TenantRateLimitConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private String tenantId;
    private long maxEventsPerSecond;
    private long maxEventsPerMinute;
    private long burstCapacity;
    private int weight;
    private boolean rateLimitEnabled;

    public TenantRateLimitConfig() {
    }

    public TenantRateLimitConfig(String tenantId) {
        this.tenantId = tenantId;
        this.maxEventsPerSecond = 1000;
        this.maxEventsPerMinute = 50000;
        this.burstCapacity = 2000;
        this.weight = 10;
        this.rateLimitEnabled = true;
    }

    public static TenantRateLimitConfig createDefault(String tenantId) {
        return new TenantRateLimitConfig(tenantId);
    }

    public String getTenantId() {
        return tenantId;
    }

    public void setTenantId(String tenantId) {
        this.tenantId = tenantId;
    }

    public long getMaxEventsPerSecond() {
        return maxEventsPerSecond;
    }

    public void setMaxEventsPerSecond(long maxEventsPerSecond) {
        this.maxEventsPerSecond = maxEventsPerSecond;
    }

    public long getMaxEventsPerMinute() {
        return maxEventsPerMinute;
    }

    public void setMaxEventsPerMinute(long maxEventsPerMinute) {
        this.maxEventsPerMinute = maxEventsPerMinute;
    }

    public long getBurstCapacity() {
        return burstCapacity;
    }

    public void setBurstCapacity(long burstCapacity) {
        this.burstCapacity = burstCapacity;
    }

    public int getWeight() {
        return weight;
    }

    public void setWeight(int weight) {
        this.weight = Math.max(1, Math.min(100, weight));
    }

    public boolean isRateLimitEnabled() {
        return rateLimitEnabled;
    }

    public void setRateLimitEnabled(boolean rateLimitEnabled) {
        this.rateLimitEnabled = rateLimitEnabled;
    }
}
