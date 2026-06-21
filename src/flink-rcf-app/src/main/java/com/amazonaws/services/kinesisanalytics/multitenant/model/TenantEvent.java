/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.model;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

public class TenantEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    private String tenantId;
    private String deviceId;
    private String eventId;
    private long timestamp;
    private Map<String, Double> measurements;
    private Map<String, String> metadata;

    public TenantEvent() {
        this.measurements = new HashMap<>();
        this.metadata = new HashMap<>();
    }

    public TenantEvent(String tenantId, String deviceId, String eventId, long timestamp) {
        this.tenantId = tenantId;
        this.deviceId = deviceId;
        this.eventId = eventId;
        this.timestamp = timestamp;
        this.measurements = new HashMap<>();
        this.metadata = new HashMap<>();
    }

    public void addMeasurement(String name, double value) {
        measurements.put(name, value);
    }

    public void addMetadata(String key, String value) {
        metadata.put(key, value);
    }

    public double[] getMeasurementValues(String[] orderedKeys) {
        double[] values = new double[orderedKeys.length];
        for (int i = 0; i < orderedKeys.length; i++) {
            values[i] = measurements.getOrDefault(orderedKeys[i], 0.0);
        }
        return values;
    }

    public Double[] getMeasurementValuesBoxed(String[] orderedKeys) {
        Double[] values = new Double[orderedKeys.length];
        for (int i = 0; i < orderedKeys.length; i++) {
            values[i] = measurements.getOrDefault(orderedKeys[i], 0.0);
        }
        return values;
    }

    public String generateIdempotencyKey() {
        return tenantId + ":" + deviceId + ":" + eventId;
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

    public Map<String, Double> getMeasurements() {
        return measurements;
    }

    public void setMeasurements(Map<String, Double> measurements) {
        this.measurements = measurements;
    }

    public Map<String, String> getMetadata() {
        return metadata;
    }

    public void setMetadata(Map<String, String> metadata) {
        this.metadata = metadata;
    }

    @Override
    public String toString() {
        return "TenantEvent{" +
                "tenantId='" + tenantId + '\'' +
                ", deviceId='" + deviceId + '\'' +
                ", eventId='" + eventId + '\'' +
                ", timestamp=" + timestamp +
                ", measurementsSize=" + measurements.size() +
                '}';
    }
}
