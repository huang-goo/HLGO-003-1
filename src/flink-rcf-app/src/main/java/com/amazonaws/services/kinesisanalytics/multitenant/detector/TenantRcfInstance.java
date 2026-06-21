/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.detector;

import com.amazon.randomcutforest.RandomCutForest;
import com.amazon.randomcutforest.util.ShingleBuilder;
import com.amazonaws.services.kinesisanalytics.multitenant.model.TenantRcfConfig;

import java.io.Serializable;

public class TenantRcfInstance implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String tenantId;
    private final String measureGroup;
    private transient RandomCutForest forest;
    private transient ShingleBuilder shingleBuilder;
    private transient double[] pointBuffer;
    private transient double[] shingleBuffer;
    private TenantRcfConfig config;
    private long lastUsedTimestamp;
    private long totalProcessedPoints;

    public TenantRcfInstance(String tenantId, String measureGroup, TenantRcfConfig config) {
        this.tenantId = tenantId;
        this.measureGroup = measureGroup;
        this.config = config;
        this.lastUsedTimestamp = System.currentTimeMillis();
        this.totalProcessedPoints = 0;
        initializeForest();
    }

    private void initializeForest() {
        int dimensions = config.getInputDimensions();
        this.pointBuffer = new double[dimensions];
        this.shingleBuilder = new ShingleBuilder(
                dimensions,
                config.getShingleSize(),
                config.isShingleCyclic()
        );
        this.shingleBuffer = new double[shingleBuilder.getShingledPointSize()];

        this.forest = RandomCutForest.builder()
                .numberOfTrees(config.getNumberOfTrees())
                .sampleSize(config.getSampleSize())
                .dimensions(shingleBuilder.getShingledPointSize())
                .lambda(config.getLambda())
                .randomSeed(config.getRandomSeed())
                .build();
    }

    public synchronized double detectAnomaly(double[] values) {
        if (forest == null) {
            initializeForest();
        }
        if (values.length != pointBuffer.length) {
            throw new IllegalArgumentException(String.format(
                    "Wrong dimensions: expected %d, got %d for tenant %s, group %s",
                    pointBuffer.length, values.length, tenantId, measureGroup));
        }

        System.arraycopy(values, 0, pointBuffer, 0, values.length);
        shingleBuilder.addPoint(pointBuffer);

        double score = 0.0;
        if (shingleBuilder.isFull()) {
            shingleBuilder.getShingle(shingleBuffer);
            score = forest.getAnomalyScore(shingleBuffer);
            forest.update(shingleBuffer);
        }

        lastUsedTimestamp = System.currentTimeMillis();
        totalProcessedPoints++;
        return score;
    }

    public synchronized void updateConfig(TenantRcfConfig newConfig) {
        if (!requiresForestRebuild(newConfig)) {
            this.config = newConfig;
            return;
        }
        this.config = newConfig;
        initializeForest();
    }

    private boolean requiresForestRebuild(TenantRcfConfig newConfig) {
        return this.config.getNumberOfTrees() != newConfig.getNumberOfTrees()
                || this.config.getSampleSize() != newConfig.getSampleSize()
                || this.config.getShingleSize() != newConfig.getShingleSize()
                || this.config.isShingleCyclic() != newConfig.isShingleCyclic()
                || this.config.getLambda() != newConfig.getLambda()
                || this.config.getRandomSeed() != newConfig.getRandomSeed()
                || this.config.getInputDimensions() != newConfig.getInputDimensions();
    }

    public String getTenantId() {
        return tenantId;
    }

    public String getMeasureGroup() {
        return measureGroup;
    }

    public TenantRcfConfig getConfig() {
        return config;
    }

    public long getLastUsedTimestamp() {
        return lastUsedTimestamp;
    }

    public long getTotalProcessedPoints() {
        return totalProcessedPoints;
    }

    public boolean isStale(long staleThresholdMs) {
        return System.currentTimeMillis() - lastUsedTimestamp > staleThresholdMs;
    }
}
