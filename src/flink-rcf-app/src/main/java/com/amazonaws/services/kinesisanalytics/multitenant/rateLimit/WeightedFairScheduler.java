/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.rateLimit;

import java.io.Serializable;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class WeightedFairScheduler implements Serializable {
    private static final long serialVersionUID = 1L;

    private final Map<String, Integer> tenantWeights;
    private final Map<String, AtomicInteger> currentDeficit;
    private final List<String> tenantQueue;
    private int currentIndex;

    public WeightedFairScheduler() {
        this.tenantWeights = new ConcurrentHashMap<>();
        this.currentDeficit = new ConcurrentHashMap<>();
        this.tenantQueue = new ArrayList<>();
        this.currentIndex = 0;
    }

    public synchronized void addTenant(String tenantId, int weight) {
        if (!tenantWeights.containsKey(tenantId)) {
            tenantWeights.put(tenantId, weight);
            currentDeficit.put(tenantId, new AtomicInteger(0));
            tenantQueue.add(tenantId);
        }
    }

    public synchronized void updateWeight(String tenantId, int weight) {
        tenantWeights.put(tenantId, Math.max(1, Math.min(100, weight)));
    }

    public synchronized String pickNext() {
        if (tenantQueue.isEmpty()) {
            return null;
        }

        int iterations = 0;
        while (iterations < tenantQueue.size() * 2) {
            String tenantId = tenantQueue.get(currentIndex);
            int weight = tenantWeights.getOrDefault(tenantId, 1);
            AtomicInteger deficit = currentDeficit.get(tenantId);

            if (deficit.get() < weight) {
                deficit.incrementAndGet();
                currentIndex = (currentIndex + 1) % tenantQueue.size();
                return tenantId;
            } else {
                deficit.set(0);
                currentIndex = (currentIndex + 1) % tenantQueue.size();
            }
            iterations++;
        }

        String tenantId = tenantQueue.get(currentIndex);
        currentIndex = (currentIndex + 1) % tenantQueue.size();
        return tenantId;
    }

    public synchronized List<String> orderTenants(List<String> inputTenants) {
        if (inputTenants == null || inputTenants.size() <= 1) {
            return inputTenants;
        }

        List<String> remaining = new ArrayList<>(inputTenants);
        List<String> ordered = new ArrayList<>();
        Map<String, Integer> tempDeficit = new HashMap<>();

        while (!remaining.isEmpty()) {
            Iterator<String> it = remaining.iterator();
            while (it.hasNext()) {
                String tenantId = it.next();
                int weight = tenantWeights.getOrDefault(tenantId, 1);
                int deficit = tempDeficit.getOrDefault(tenantId, 0);

                if (deficit < weight) {
                    ordered.add(tenantId);
                    tempDeficit.put(tenantId, deficit + 1);
                    it.remove();
                } else {
                    tempDeficit.put(tenantId, 0);
                }
            }
        }

        return ordered;
    }

    public synchronized void resetDeficits() {
        for (AtomicInteger deficit : currentDeficit.values()) {
            deficit.set(0);
        }
    }

    public Map<String, Integer> getTenantWeights() {
        return new HashMap<>(tenantWeights);
    }
}
