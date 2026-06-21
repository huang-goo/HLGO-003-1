/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.model;

import java.io.Serializable;

public class AuditEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum AuditType {
        CONFIG_UPDATE,
        RATE_LIMIT,
        ANOMALY_DETECTED,
        DATA_INGEST,
        SINK_WRITE,
        ERROR,
        TENANT_CREATED,
        TENANT_DISABLED
    }

    private String auditId;
    private AuditType auditType;
    private String tenantId;
    private String operator;
    private long timestamp;
    private String beforeState;
    private String afterState;
    private String detail;
    private boolean success;

    public AuditEvent() {
        this.timestamp = System.currentTimeMillis();
    }

    public AuditEvent(AuditType auditType, String tenantId, String detail) {
        this.auditType = auditType;
        this.tenantId = tenantId;
        this.detail = detail;
        this.timestamp = System.currentTimeMillis();
        this.success = true;
        this.auditId = java.util.UUID.randomUUID().toString();
    }

    public static AuditEvent configUpdate(String tenantId, String beforeState, String afterState, String operator) {
        AuditEvent event = new AuditEvent(AuditType.CONFIG_UPDATE, tenantId, "RCF configuration updated");
        event.beforeState = beforeState;
        event.afterState = afterState;
        event.operator = operator;
        return event;
    }

    public static AuditEvent rateLimit(String tenantId, long count, long limit) {
        return new AuditEvent(AuditType.RATE_LIMIT, tenantId,
                "Rate limit exceeded: count=" + count + ", limit=" + limit);
    }

    public static AuditEvent anomalyDetected(String tenantId, String deviceId, double score) {
        return new AuditEvent(AuditType.ANOMALY_DETECTED, tenantId,
                "Anomaly detected on device=" + deviceId + ", score=" + score);
    }

    public static AuditEvent sinkWrite(String tenantId, int recordCount, boolean success) {
        AuditEvent event = new AuditEvent(AuditType.SINK_WRITE, tenantId,
                "Sink write: recordCount=" + recordCount);
        event.success = success;
        return event;
    }

    public static AuditEvent error(String tenantId, String errorMsg) {
        AuditEvent event = new AuditEvent(AuditType.ERROR, tenantId, errorMsg);
        event.success = false;
        return event;
    }

    public String getAuditId() {
        return auditId;
    }

    public void setAuditId(String auditId) {
        this.auditId = auditId;
    }

    public AuditType getAuditType() {
        return auditType;
    }

    public void setAuditType(AuditType auditType) {
        this.auditType = auditType;
    }

    public String getTenantId() {
        return tenantId;
    }

    public void setTenantId(String tenantId) {
        this.tenantId = tenantId;
    }

    public String getOperator() {
        return operator;
    }

    public void setOperator(String operator) {
        this.operator = operator;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public String getBeforeState() {
        return beforeState;
    }

    public void setBeforeState(String beforeState) {
        this.beforeState = beforeState;
    }

    public String getAfterState() {
        return afterState;
    }

    public void setAfterState(String afterState) {
        this.afterState = afterState;
    }

    public String getDetail() {
        return detail;
    }

    public void setDetail(String detail) {
        this.detail = detail;
    }

    public boolean isSuccess() {
        return success;
    }

    public void setSuccess(boolean success) {
        this.success = success;
    }

    @Override
    public String toString() {
        return "AuditEvent{" +
                "auditType=" + auditType +
                ", tenantId='" + tenantId + '\'' +
                ", detail='" + detail + '\'' +
                ", success=" + success +
                '}';
    }
}
