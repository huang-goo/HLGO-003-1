/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.config;

import com.amazonaws.services.kinesisanalytics.multitenant.model.TenantRcfConfig;
import com.amazonaws.services.kinesisanalytics.multitenant.rateLimit.TenantRateLimitConfig;
import com.amazonaws.services.kinesisanalytics.multitenant.state.MultiTenantAnomalyDetectorProcess;
import com.google.gson.Gson;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;

public class ConfigBroadcastFunction extends BroadcastProcessFunction<String, String, String> {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(ConfigBroadcastFunction.class);

    public static final MapStateDescriptor<String, TenantRcfConfig> RCF_CONFIG_DESCRIPTOR =
            new MapStateDescriptor<>(
                    "rcf-config-broadcast",
                    TypeInformation.of(new TypeHint<String>() {}),
                    TypeInformation.of(new TypeHint<TenantRcfConfig>() {})
            );

    public static final MapStateDescriptor<String, TenantRateLimitConfig> RATE_CONFIG_DESCRIPTOR =
            new MapStateDescriptor<>(
                    "rate-config-broadcast",
                    TypeInformation.of(new TypeHint<String>() {}),
                    TypeInformation.of(new TypeHint<TenantRateLimitConfig>() {})
            );

    private transient Gson gson;
    private final MultiTenantAnomalyDetectorProcess detector;

    public ConfigBroadcastFunction(MultiTenantAnomalyDetectorProcess detector) {
        this.detector = detector;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        this.gson = new Gson();
    }

    @Override
    public void processElement(String event, ReadOnlyContext ctx, Collector<String> out) {
        try {
            ReadOnlyBroadcastState<String, TenantRcfConfig> rcfConfigs =
                    ctx.getBroadcastState(RCF_CONFIG_DESCRIPTOR);

            String tenantId = extractTenantIdFromEvent(event);
            if (tenantId != null) {
                TenantRcfConfig rcfConfig = rcfConfigs.get(tenantId);
                if (rcfConfig != null && detector != null) {
                    detector.updateRcfConfig(rcfConfig);
                }
            }
        } catch (Exception e) {
            logger.error("Error processing broadcast state in element", e);
        }
        out.collect(event);
    }

    @Override
    public void processBroadcastElement(String configJson, Context ctx, Collector<String> out) {
        try {
            ConfigUpdate update = gson.fromJson(configJson, ConfigUpdate.class);
            if (update == null || update.tenantId == null) {
                logger.warn("Invalid config update received");
                return;
            }

            logger.info("Processing config update for tenant {}, type={}",
                    update.tenantId, update.configType);

            if ("rcf".equalsIgnoreCase(update.configType)) {
                TenantRcfConfig config = gson.fromJson(gson.toJson(update.payload), TenantRcfConfig.class);
                if (config != null) {
                    config.setTenantId(update.tenantId);
                    BroadcastState<String, TenantRcfConfig> state =
                            ctx.getBroadcastState(RCF_CONFIG_DESCRIPTOR);
                    state.put(update.tenantId, config);
                    if (detector != null) {
                        detector.updateRcfConfig(config);
                    }
                    logger.info("Updated RCF config for tenant {} to version {}",
                            update.tenantId, config.getConfigVersion());
                }
            } else if ("rate".equalsIgnoreCase(update.configType)) {
                TenantRateLimitConfig config = gson.fromJson(gson.toJson(update.payload), TenantRateLimitConfig.class);
                if (config != null) {
                    config.setTenantId(update.tenantId);
                    BroadcastState<String, TenantRateLimitConfig> state =
                            ctx.getBroadcastState(RATE_CONFIG_DESCRIPTOR);
                    state.put(update.tenantId, config);
                    if (detector != null) {
                        detector.updateRateLimitConfig(config);
                    }
                    logger.info("Updated rate limit config for tenant {}", update.tenantId);
                }
            } else {
                logger.warn("Unknown config type: {}", update.configType);
            }
        } catch (Exception e) {
            logger.error("Error processing broadcast config update", e);
        }
    }

    private String extractTenantIdFromEvent(String json) {
        try {
            RawEvent e = gson.fromJson(json, RawEvent.class);
            if (e.tenant_id != null) return e.tenant_id;
            if (e.tenantId != null) return e.tenantId;
        } catch (Exception ignored) {
        }
        return null;
    }

    public static class ConfigUpdate implements Serializable {
        private static final long serialVersionUID = 1L;
        public String tenantId;
        public String configType;
        public Object payload;
    }

    public static class RawEvent implements Serializable {
        private static final long serialVersionUID = 1L;
        public String tenant_id;
        public String tenantId;
    }
}
