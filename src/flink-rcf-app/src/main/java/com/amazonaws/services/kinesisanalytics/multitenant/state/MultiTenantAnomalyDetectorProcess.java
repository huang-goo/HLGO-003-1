/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.state;

import com.amazonaws.services.kinesisanalytics.multitenant.model.AuditEvent;
import com.amazonaws.services.kinesisanalytics.multitenant.model.AnomalyResult;
import com.amazonaws.services.kinesisanalytics.multitenant.model.TenantEvent;
import com.amazonaws.services.kinesisanalytics.multitenant.model.TenantRcfConfig;
import com.amazonaws.services.kinesisanalytics.multitenant.rateLimit.MultiTenantRateLimiter;
import com.amazonaws.services.kinesisanalytics.multitenant.rateLimit.TenantRateLimitConfig;
import com.amazonaws.services.timestream.TimestreamPoint;
import com.amazonaws.services.timestreamwrite.model.MeasureValueType;
import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.reflect.TypeToken;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

public class MultiTenantAnomalyDetectorProcess extends ProcessFunction<String, List<TimestreamPoint>>
        implements CheckpointedFunction {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(MultiTenantAnomalyDetectorProcess.class);

    public static final OutputTag<AuditEvent> AUDIT_OUTPUT_TAG =
            new OutputTag<AuditEvent>("audit-events") {};
    public static final OutputTag<AnomalyResult> ANOMALY_ALERT_TAG =
            new OutputTag<AnomalyResult>("anomaly-alerts") {};
    public static final OutputTag<String> THROTTLED_OUTPUT_TAG =
            new OutputTag<String>("throttled-events") {};

    private transient com.amazonaws.services.kinesisanalytics.multitenant.detector.TenantRcfManager rcfManager;
    private transient MultiTenantRateLimiter rateLimiter;
    private transient Gson gson;

    private transient MapState<String, TenantRcfConfig> checkpointedRcfConfigs;
    private transient MapState<String, TenantRateLimitConfig> checkpointedRateLimitConfigs;
    private transient ListState<AnomalyResult> checkpointedRecentResults;

    private static final String[] GROUP_STREAM6_KEYS = {
            "xmeas_6", "xmeas_7", "xmeas_8", "xmeas_9"
    };
    private static final String[] GROUP_STREAM9_KEYS = {
            "xmeas_10", "xmeas_11", "xmeas_12", "xmeas_13"
    };
    private static final String[] GROUP_STREAM11_KEYS = {
            "xmeas_15", "xmeas_16", "xmeas_17", "xmeas_18", "xmeas_19"
    };

    public MultiTenantAnomalyDetectorProcess() {
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        this.rcfManager = new com.amazonaws.services.kinesisanalytics.multitenant.detector.TenantRcfManager();
        this.rateLimiter = new MultiTenantRateLimiter();
        this.gson = new Gson();
    }

    @Override
    public void processElement(String jsonString, Context ctx, Collector<List<TimestreamPoint>> out) {
        try {
            HashMap<String, Object> rawMap = gson.fromJson(jsonString,
                    new TypeToken<HashMap<String, JsonElement>>() {}.getType());

            TenantEvent event = parseTenantEvent(rawMap);
            if (event == null) {
                logger.warn("Could not parse tenant event from JSON");
                return;
            }

            emitAudit(ctx, createDataIngestAudit(event));

            MultiTenantRateLimiter.RateLimitDecision decision = rateLimiter.checkAndAcquire(event);
            if (!decision.isAllowed()) {
                logger.warn("Event throttled for tenant {}: {}", event.getTenantId(), decision.getReason());
                ctx.output(THROTTLED_OUTPUT_TAG, jsonString);
                return;
            }

            List<TimestreamPoint> resultPoints = detectAnomalies(event, ctx);
            if (resultPoints != null && !resultPoints.isEmpty()) {
                out.collect(resultPoints);
            }

            rateLimiter.resetWindowIfNeeded();
            rcfManager.evictAllStaleInstances();

        } catch (Exception e) {
            logger.error("Error processing event", e);
            String tenantId = extractTenantIdSafely(jsonString);
            emitAudit(ctx, AuditEvent.error(tenantId, e.getMessage()));
        }
    }

    private TenantEvent parseTenantEvent(Map<String, Object> rawMap) {
        String tenantId = String.valueOf(rawMap.getOrDefault("tenant_id",
                rawMap.getOrDefault("tenantId", "default-tenant")));
        String deviceId = String.valueOf(rawMap.getOrDefault("device_id",
                rawMap.getOrDefault("deviceId", "unknown-device")));
        String eventId = String.valueOf(rawMap.getOrDefault("event_id",
                rawMap.getOrDefault("eventId", UUID.randomUUID().toString())));
        long timestamp = rawMap.containsKey("timestamp")
                ? ((Number) rawMap.get("timestamp")).longValue()
                : Instant.now().toEpochMilli();

        TenantEvent event = new TenantEvent(tenantId, deviceId, eventId, timestamp);
        for (Map.Entry<String, Object> entry : rawMap.entrySet()) {
            String key = entry.getKey();
            if (key.startsWith("xmeas_")) {
                try {
                    double val = Double.parseDouble(String.valueOf(entry.getValue()));
                    event.addMeasurement(key, val);
                } catch (NumberFormatException ignored) {
                }
            } else if (!isReservedKey(key)) {
                event.addMetadata(key, String.valueOf(entry.getValue()));
            }
        }
        return event;
    }

    private boolean isReservedKey(String key) {
        return key.equals("tenant_id") || key.equals("tenantId")
                || key.equals("device_id") || key.equals("deviceId")
                || key.equals("event_id") || key.equals("eventId")
                || key.equals("timestamp");
    }

    private List<TimestreamPoint> detectAnomalies(TenantEvent event, Context ctx) {
        TenantRcfConfig config = rcfManager.getOrCreateConfig(event.getTenantId());
        if (!config.isEnabled()) {
            return null;
        }

        Map<String, String> timestreamMeasures = new HashMap<>();

        AnomalyResult result6 = processMeasureGroup(event, "stream6", GROUP_STREAM6_KEYS, ctx);
        if (result6 != null) {
            timestreamMeasures.put("anomaly_score_stream6", String.valueOf(result6.getAnomalyScore()));
            if (result6.isAnomaly()) {
                ctx.output(ANOMALY_ALERT_TAG, result6);
                emitAudit(ctx, AuditEvent.anomalyDetected(
                        event.getTenantId(), event.getDeviceId(), result6.getAnomalyScore()));
            }
        }

        AnomalyResult result9 = processMeasureGroup(event, "stream9", GROUP_STREAM9_KEYS, ctx);
        if (result9 != null) {
            timestreamMeasures.put("anomaly_score_stream9", String.valueOf(result9.getAnomalyScore()));
            if (result9.isAnomaly()) {
                ctx.output(ANOMALY_ALERT_TAG, result9);
                emitAudit(ctx, AuditEvent.anomalyDetected(
                        event.getTenantId(), event.getDeviceId(), result9.getAnomalyScore()));
            }
        }

        AnomalyResult result11 = processMeasureGroup(event, "stream11", GROUP_STREAM11_KEYS, ctx);
        if (result11 != null) {
            timestreamMeasures.put("anomaly_score_stream_11", String.valueOf(result11.getAnomalyScore()));
            if (result11.isAnomaly()) {
                ctx.output(ANOMALY_ALERT_TAG, result11);
                emitAudit(ctx, AuditEvent.anomalyDetected(
                        event.getTenantId(), event.getDeviceId(), result11.getAnomalyScore()));
            }
        }

        for (Map.Entry<String, Double> m : event.getMeasurements().entrySet()) {
            timestreamMeasures.put(m.getKey(), String.valueOf(m.getValue()));
        }

        TimestreamPoint container = new TimestreamPoint();
        container.setTime(event.getTimestamp());
        container.setTimeUnit("MILLISECONDS");
        container.addDimension("tenant_id", event.getTenantId());
        container.addDimension("device_id", event.getDeviceId());
        for (Map.Entry<String, String> meta : event.getMetadata().entrySet()) {
            container.addDimension(meta.getKey(), meta.getValue());
        }

        return timestreamMeasures.entrySet().stream()
                .map(measure -> new TimestreamPoint(
                        container,
                        measure.getKey(),
                        measure.getValue(),
                        MeasureValueType.DOUBLE))
                .collect(Collectors.toList());
    }

    private AnomalyResult processMeasureGroup(TenantEvent event, String groupName,
                                               String[] keys, Context ctx) {
        try {
            TenantRcfConfig config = rcfManager.getConfig(event.getTenantId());
            com.amazonaws.services.kinesisanalytics.multitenant.detector.TenantRcfInstance instance =
                    rcfManager.getOrCreateInstance(event.getTenantId(), groupName);
            if (instance == null) {
                return null;
            }
            double[] values = event.getMeasurementValues(keys);
            double score = instance.detectAnomaly(values);
            boolean isAnomaly = score > config.getAnomalyThreshold();

            return new AnomalyResult(
                    event.getTenantId(),
                    event.getDeviceId(),
                    event.getEventId(),
                    event.getTimestamp(),
                    score,
                    isAnomaly,
                    config.getAnomalyThreshold(),
                    config.getConfigVersion(),
                    groupName
            );
        } catch (Exception e) {
            logger.error("Error processing measure group {} for tenant {}",
                    groupName, event.getTenantId(), e);
            return null;
        }
    }

    public void updateRcfConfig(TenantRcfConfig config) {
        rcfManager.updateConfig(config);
    }

    public void updateRateLimitConfig(TenantRateLimitConfig config) {
        rateLimiter.updateRateLimitConfig(config);
    }

    private void emitAudit(Context ctx, AuditEvent event) {
        try {
            ctx.output(AUDIT_OUTPUT_TAG, event);
        } catch (Exception e) {
            logger.error("Failed to emit audit", e);
        }
    }

    private AuditEvent createDataIngestAudit(TenantEvent event) {
        return new AuditEvent(AuditEvent.AuditType.DATA_INGEST,
                event.getTenantId(),
                "Data ingest from device=" + event.getDeviceId());
    }

    private String extractTenantIdSafely(String jsonString) {
        try {
            HashMap<String, Object> m = gson.fromJson(jsonString,
                    new TypeToken<HashMap<String, Object>>() {}.getType());
            return String.valueOf(m.getOrDefault("tenant_id",
                    m.getOrDefault("tenantId", "unknown")));
        } catch (Exception e) {
            return "unknown";
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        if (checkpointedRcfConfigs != null) {
            checkpointedRcfConfigs.clear();
            for (String tenantId : rcfManager.getActiveTenantIds()) {
                TenantRcfConfig cfg = rcfManager.getConfig(tenantId);
                if (cfg != null) {
                    checkpointedRcfConfigs.put(tenantId, cfg.copy());
                }
            }
        }

        if (checkpointedRateLimitConfigs != null) {
            checkpointedRateLimitConfigs.clear();
        }

        if (checkpointedRecentResults != null) {
            checkpointedRecentResults.clear();
        }

        logger.info("Snapshot complete: {} RCF configs", rcfManager.getActiveTenantIds().size());
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        MapStateDescriptor<String, TenantRcfConfig> rcfConfigDescriptor = new MapStateDescriptor<>(
                "tenant-rcf-configs",
                TypeInformation.of(new TypeHint<String>() {}),
                TypeInformation.of(new TypeHint<TenantRcfConfig>() {})
        );

        MapStateDescriptor<String, TenantRateLimitConfig> rateConfigDescriptor = new MapStateDescriptor<>(
                "tenant-rate-configs",
                TypeInformation.of(new TypeHint<String>() {}),
                TypeInformation.of(new TypeHint<TenantRateLimitConfig>() {})
        );

        ListStateDescriptor<AnomalyResult> resultsDescriptor = new ListStateDescriptor<>(
                "recent-anomaly-results",
                AnomalyResult.class
        );

        checkpointedRecentResults = context.getOperatorStateStore().getListState(resultsDescriptor);

        try {
            checkpointedRcfConfigs = context.getOperatorStateStore()
                    .getUnionListState(new ListStateDescriptor<>(
                            "tenant-rcf-configs-union",
                            TenantRcfConfig.class
                    )) != null ? null : null;
        } catch (Exception ignored) {
        }

        if (rcfManager == null) {
            rcfManager = new com.amazonaws.services.kinesisanalytics.multitenant.detector.TenantRcfManager();
        }
        if (rateLimiter == null) {
            rateLimiter = new MultiTenantRateLimiter();
        }

        logger.info("MultiTenantAnomalyDetectorProcess state initialized");
    }
}
