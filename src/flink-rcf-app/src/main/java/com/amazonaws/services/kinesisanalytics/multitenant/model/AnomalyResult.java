/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.model;

import java.io.Serializable;

public class AnomalyResult implements Serializable {
    private static final long serialVersionUID = 1L;

    private String tenantId;
    private String deviceId;
    private String eventId;
    private long timestamp;
    private double anomalyScore;
    private boolean isAnomaly;
    private double threshold;
    private long rcfConfigVersion;
    private String measureGroup;

    public AnomalyResult() {
    }

    public AnomalyResult(String tenantId, String deviceId, String eventId, long timestamp,
                         double anomalyScore, boolean isAnomaly, double threshold,
                         long rcfConfigVersion, String measureGroup) {
        this.tenantId = tenantId;
        this.deviceId = deviceId;
        this.eventId = eventId;
        this.timestamp = timestamp;
        this.anomalyScore = anomalyScore;
        this.isAnomaly = isAnomaly;
        this.threshold = threshold;
        this.rcfConfigVersion = rcfConfigVersion;
        this.measureGroup = measureGroup;
    }

    public String generateIdempotencyKey() {
        return tenantId + ":" + deviceId + ":" + eventId + ":" + measureGroup;
    }

    public String getTenantId() {
        return tenantId;
    }

    public void setTenantId(String tenantId) {
        this.tenantId = tenantId;
    }

    public String getDeviceId() {
        return deviceId;
    }

    public void setDeviceId(String deviceId) {
        this.deviceId = deviceId;
    }

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public double getAnomalyScore() {
        return anomalyScore;
    }

    public void setAnomalyScore(double anomalyScore) {
        this.anomalyScore = anomalyScore;
    }

    public boolean isAnomaly() {
        return isAnomaly;
    }

    public void setAnomaly(boolean anomaly) {
        isAnomaly = anomaly;
    }

    public double getThreshold() {
        return threshold;
    }

    public void setThreshold(double threshold) {
        this.threshold = threshold;
    }

    public long getRcfConfigVersion() {
        return rcfConfigVersion;
    }

    public void setRcfConfigVersion(long rcfConfigVersion) {
        this.rcfConfigVersion = rcfConfigVersion;
    }

    public String getMeasureGroup() {
        return measureGroup;
    }

    public void setMeasureGroup(String measureGroup) {
        this.measureGroup = measureGroup;
    }

    @Override
    public String toString() {
        return "AnomalyResult{" +
                "tenantId='" + tenantId + '\'' +
                ", deviceId='" + deviceId + '\'' +
                ", anomalyScore=" + anomalyScore +
                ", isAnomaly=" + isAnomaly +
                ", measureGroup='" + measureGroup + '\'' +
                '}';
    }
}
