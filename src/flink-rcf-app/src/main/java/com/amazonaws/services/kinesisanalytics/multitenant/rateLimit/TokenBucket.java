/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.rateLimit;

import java.io.Serializable;

public class TokenBucket implements Serializable {
    private static final long serialVersionUID = 1L;

    private final long capacity;
    private final long refillTokensPerPeriod;
    private final long refillPeriodMs;
    private long availableTokens;
    private long lastRefillTimestamp;
    private long totalThrottled;
    private long totalAllowed;

    public TokenBucket(long capacity, long refillTokensPerPeriod, long refillPeriodMs) {
        this.capacity = capacity;
        this.refillTokensPerPeriod = refillTokensPerPeriod;
        this.refillPeriodMs = refillPeriodMs;
        this.availableTokens = capacity;
        this.lastRefillTimestamp = System.currentTimeMillis();
        this.totalThrottled = 0;
        this.totalAllowed = 0;
    }

    public synchronized boolean tryAcquire(int tokens) {
        refill();
        if (availableTokens >= tokens) {
            availableTokens -= tokens;
            totalAllowed++;
            return true;
        }
        totalThrottled++;
        return false;
    }

    public synchronized boolean tryAcquire() {
        return tryAcquire(1);
    }

    private void refill() {
        long now = System.currentTimeMillis();
        long elapsed = now - lastRefillTimestamp;
        if (elapsed >= refillPeriodMs) {
            long refillPeriods = elapsed / refillPeriodMs;
            long tokensToAdd = refillPeriods * refillTokensPerPeriod;
            availableTokens = Math.min(capacity, availableTokens + tokensToAdd);
            lastRefillTimestamp = now - (elapsed % refillPeriodMs);
        }
    }

    public synchronized double getAvailableTokens() {
        refill();
        return availableTokens;
    }

    public long getTotalThrottled() {
        return totalThrottled;
    }

    public long getTotalAllowed() {
        return totalAllowed;
    }

    public double getThrottleRate() {
        long total = totalAllowed + totalThrottled;
        if (total == 0) return 0.0;
        return (double) totalThrottled / total;
    }
}
