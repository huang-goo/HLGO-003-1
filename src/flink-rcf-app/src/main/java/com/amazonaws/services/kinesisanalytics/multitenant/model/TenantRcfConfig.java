/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.model;

import java.io.Serializable;
import java.util.Objects;

public class TenantRcfConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private String tenantId;
    private int numberOfTrees;
    private int sampleSize;
    private int shingleSize;
    private boolean shingleCyclic;
    private double lambda;
    private int randomSeed;
    private double anomalyThreshold;
    private long configVersion;
    private long lastUpdateTimestamp;
    private boolean enabled;
    private int inputDimensions;

    public TenantRcfConfig() {
    }

    public TenantRcfConfig(String tenantId) {
        this.tenantId = tenantId;
        this.numberOfTrees = 50;
        this.sampleSize = 8192;
        this.shingleSize = 1;
        this.shingleCyclic = false;
        this.lambda = 0.00001220703125;
        this.randomSeed = 42;
        this.anomalyThreshold = 1.0;
        this.configVersion = 1L;
        this.lastUpdateTimestamp = System.currentTimeMillis();
        this.enabled = true;
        this.inputDimensions = 22;
    }

    public static TenantRcfConfig createDefault(String tenantId) {
        return new TenantRcfConfig(tenantId);
    }

    public TenantRcfConfig copy() {
        TenantRcfConfig copy = new TenantRcfConfig();
        copy.tenantId = this.tenantId;
        copy.numberOfTrees = this.numberOfTrees;
        copy.sampleSize = this.sampleSize;
        copy.shingleSize = this.shingleSize;
        copy.shingleCyclic = this.shingleCyclic;
        copy.lambda = this.lambda;
        copy.randomSeed = this.randomSeed;
        copy.anomalyThreshold = this.anomalyThreshold;
        copy.configVersion = this.configVersion;
        copy.lastUpdateTimestamp = this.lastUpdateTimestamp;
        copy.enabled = this.enabled;
        copy.inputDimensions = this.inputDimensions;
        return copy;
    }

    public int getShingledDimensions() {
        return inputDimensions * shingleSize;
    }

    public String getTenantId() {
        return tenantId;
    }

    public void setTenantId(String tenantId) {
        this.tenantId = tenantId;
    }

    public int getNumberOfTrees() {
        return numberOfTrees;
    }

    public void setNumberOfTrees(int numberOfTrees) {
        this.numberOfTrees = numberOfTrees;
    }

    public int getSampleSize() {
        return sampleSize;
    }

    public void setSampleSize(int sampleSize) {
        this.sampleSize = sampleSize;
    }

    public int getShingleSize() {
        return shingleSize;
    }

    public void setShingleSize(int shingleSize) {
        this.shingleSize = shingleSize;
    }

    public boolean isShingleCyclic() {
        return shingleCyclic;
    }

    public void setShingleCyclic(boolean shingleCyclic) {
        this.shingleCyclic = shingleCyclic;
    }

    public double getLambda() {
        return lambda;
    }

    public void setLambda(double lambda) {
        this.lambda = lambda;
    }

    public int getRandomSeed() {
        return randomSeed;
    }

    public void setRandomSeed(int randomSeed) {
        this.randomSeed = randomSeed;
    }

    public double getAnomalyThreshold() {
        return anomalyThreshold;
    }

    public void setAnomalyThreshold(double anomalyThreshold) {
        this.anomalyThreshold = anomalyThreshold;
    }

    public long getConfigVersion() {
        return configVersion;
    }

    public void setConfigVersion(long configVersion) {
        this.configVersion = configVersion;
    }

    public long getLastUpdateTimestamp() {
        return lastUpdateTimestamp;
    }

    public void setLastUpdateTimestamp(long lastUpdateTimestamp) {
        this.lastUpdateTimestamp = lastUpdateTimestamp;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public int getInputDimensions() {
        return inputDimensions;
    }

    public void setInputDimensions(int inputDimensions) {
        this.inputDimensions = inputDimensions;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        TenantRcfConfig that = (TenantRcfConfig) o;
        return configVersion == that.configVersion &&
                Objects.equals(tenantId, that.tenantId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(tenantId, configVersion);
    }

    @Override
    public String toString() {
        return "TenantRcfConfig{" +
                "tenantId='" + tenantId + '\'' +
                ", numberOfTrees=" + numberOfTrees +
                ", sampleSize=" + sampleSize +
                ", shingleSize=" + shingleSize +
                ", anomalyThreshold=" + anomalyThreshold +
                ", configVersion=" + configVersion +
                ", enabled=" + enabled +
                '}';
    }
}
