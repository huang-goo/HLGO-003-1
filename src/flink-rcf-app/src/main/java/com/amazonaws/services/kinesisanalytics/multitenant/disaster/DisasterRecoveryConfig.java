/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.disaster;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.filesystem.FsStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.net.URI;
import java.util.concurrent.TimeUnit;

public class DisasterRecoveryConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(DisasterRecoveryConfig.class);

    private long checkpointIntervalMs;
    private long checkpointTimeoutMs;
    private int maxConcurrentCheckpoints;
    private long minPauseBetweenCheckpointsMs;
    private int failureRateRestartAttempts;
    private long failureRateIntervalMs;
    private long failureRateDelayMs;
    private int fixedDelayRestartAttempts;
    private long fixedDelayMs;
    private String stateBackendType;
    private String checkpointDir;
    private String savepointDir;
    private boolean enableIncrementalCheckpoints;
    private boolean enableUnalignedCheckpoints;
    private boolean enableExternalizedCheckpoints;
    private int checkpointRetentionNum;
    private String restartStrategyType;

    public DisasterRecoveryConfig() {
        this.checkpointIntervalMs = 60_000L;
        this.checkpointTimeoutMs = 10 * 60_000L;
        this.maxConcurrentCheckpoints = 1;
        this.minPauseBetweenCheckpointsMs = 30_000L;
        this.failureRateRestartAttempts = 10;
        this.failureRateIntervalMs = 5 * 60_000L;
        this.failureRateDelayMs = 10_000L;
        this.fixedDelayRestartAttempts = 5;
        this.fixedDelayMs = 10_000L;
        this.stateBackendType = "filesystem";
        this.checkpointDir = null;
        this.savepointDir = null;
        this.enableIncrementalCheckpoints = true;
        this.enableUnalignedCheckpoints = true;
        this.enableExternalizedCheckpoints = true;
        this.checkpointRetentionNum = 3;
        this.restartStrategyType = "failure-rate";
    }

    public static DisasterRecoveryConfig productionDefault() {
        return new DisasterRecoveryConfig();
    }

    public void applyToEnvironment(StreamExecutionEnvironment env) {
        configureCheckpointing(env);
        configureRestartStrategy(env);
        configureStateBackend(env);
        logger.info("Disaster recovery config applied: type={}, interval={}ms, restart={}",
                stateBackendType, checkpointIntervalMs, restartStrategyType);
    }

    private void configureCheckpointing(StreamExecutionEnvironment env) {
        env.enableCheckpointing(checkpointIntervalMs, CheckpointingMode.EXACTLY_ONCE);

        CheckpointConfig config = env.getCheckpointConfig();
        config.setCheckpointTimeout(checkpointTimeoutMs);
        config.setMaxConcurrentCheckpoints(maxConcurrentCheckpoints);
        config.setMinPauseBetweenCheckpoints(minPauseBetweenCheckpointsMs);
        config.setTolerableCheckpointFailureNumber(3);

        if (enableExternalizedCheckpoints) {
            config.enableExternalizedCheckpoints(
                    CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
            );
        }
    }

    private void configureRestartStrategy(StreamExecutionEnvironment env) {
        switch (restartStrategyType.toLowerCase()) {
            case "failure-rate":
                env.setRestartStrategy(RestartStrategies.failureRateRestart(
                        failureRateRestartAttempts,
                        Time.of(failureRateIntervalMs, TimeUnit.MILLISECONDS),
                        Time.of(failureRateDelayMs, TimeUnit.MILLISECONDS)
                ));
                break;
            case "fixed-delay":
                env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                        fixedDelayRestartAttempts,
                        Time.of(fixedDelayMs, TimeUnit.MILLISECONDS)
                ));
                break;
            case "no-restart":
                env.setRestartStrategy(RestartStrategies.noRestart());
                break;
            default:
                env.setRestartStrategy(RestartStrategies.failureRateRestart(
                        failureRateRestartAttempts,
                        Time.of(failureRateIntervalMs, TimeUnit.MILLISECONDS),
                        Time.of(failureRateDelayMs, TimeUnit.MILLISECONDS)
                ));
        }
    }

    private void configureStateBackend(StreamExecutionEnvironment env) {
        try {
            StateBackend backend = null;
            switch (stateBackendType.toLowerCase()) {
                case "rocksdb":
                case "filesystem":
                    if (checkpointDir != null && !checkpointDir.isEmpty()) {
                        try {
                            backend = new FsStateBackend(new URI(checkpointDir));
                        } catch (Exception e) {
                            backend = new FsStateBackend(checkpointDir);
                        }
                    }
                    break;
                case "memory":
                default:
                    break;
            }
            if (backend != null) {
                env.setStateBackend(backend);
                logger.info("State backend configured: {} with dir={}", stateBackendType, checkpointDir);
            }
        } catch (Exception e) {
            logger.error("Failed to configure state backend, using default", e);
        }

        if (savepointDir != null && !savepointDir.isEmpty()) {
            try {
                Configuration config = new Configuration();
                config.set(CheckpointingOptions.SAVEPOINT_DIRECTORY, savepointDir);
                env.getConfig().configure(config, null);
            } catch (Exception e) {
                logger.warn("Could not set savepoint directory", e);
            }
        }
    }

    public DisasterRecoveryConfig withCheckpointIntervalMs(long checkpointIntervalMs) {
        this.checkpointIntervalMs = checkpointIntervalMs;
        return this;
    }

    public DisasterRecoveryConfig withStateBackendType(String stateBackendType) {
        this.stateBackendType = stateBackendType;
        return this;
    }

    public DisasterRecoveryConfig withCheckpointDir(String checkpointDir) {
        this.checkpointDir = checkpointDir;
        return this;
    }

    public DisasterRecoveryConfig withRestartStrategyType(String restartStrategyType) {
        this.restartStrategyType = restartStrategyType;
        return this;
    }

    public long getCheckpointIntervalMs() {
        return checkpointIntervalMs;
    }

    public String getStateBackendType() {
        return stateBackendType;
    }

    public String getRestartStrategyType() {
        return restartStrategyType;
    }

    public int getFailureRateRestartAttempts() {
        return failureRateRestartAttempts;
    }

    public long getFailureRateIntervalMs() {
        return failureRateIntervalMs;
    }

    public boolean isEnableIncrementalCheckpoints() {
        return enableIncrementalCheckpoints;
    }

    public boolean isEnableExternalizedCheckpoints() {
        return enableExternalizedCheckpoints;
    }
}
