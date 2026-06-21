/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant;

import com.amazonaws.services.kinesisanalytics.multitenant.audit.AuditLogSink;
import com.amazonaws.services.kinesisanalytics.multitenant.config.ConfigBroadcastFunction;
import com.amazonaws.services.kinesisanalytics.multitenant.disaster.DisasterRecoveryConfig;
import com.amazonaws.services.kinesisanalytics.multitenant.model.AuditEvent;
import com.amazonaws.services.kinesisanalytics.multitenant.model.AnomalyResult;
import com.amazonaws.services.kinesisanalytics.multitenant.sink.MultiTenantTimestreamSink;
import com.amazonaws.services.kinesisanalytics.multitenant.state.MultiTenantAnomalyDetectorProcess;
import com.amazonaws.services.kinesisanalytics.runtime.KinesisAnalyticsRuntime;
import com.amazonaws.services.kinesisanalytics.utils.ParameterToolUtils;
import com.amazonaws.services.timestream.TimestreamInitializer;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kinesis.FlinkKinesisConsumer;
import org.apache.flink.streaming.connectors.kinesis.config.AWSConfigConstants;
import org.apache.flink.streaming.connectors.kinesis.config.ConsumerConfigConstants;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Map;
import java.util.Properties;

public class MultiTenantStreamingJob {
    private static final Logger logger = LoggerFactory.getLogger(MultiTenantStreamingJob.class);

    private static final String DEFAULT_INPUT_STREAM_NAME = "tep-ingest";
    private static final String DEFAULT_CONFIG_STREAM_NAME = "tep-config-updates";
    private static final String DEFAULT_REGION_NAME = "eu-central-1";

    public static final OutputTag<AuditEvent> AUDIT_OUTPUT_TAG =
            MultiTenantAnomalyDetectorProcess.AUDIT_OUTPUT_TAG;
    public static final OutputTag<AnomalyResult> ANOMALY_ALERT_TAG =
            MultiTenantAnomalyDetectorProcess.ANOMALY_ALERT_TAG;
    public static final OutputTag<String> THROTTLED_OUTPUT_TAG =
            MultiTenantAnomalyDetectorProcess.THROTTLED_OUTPUT_TAG;

    public static DataStream<String> createKinesisSource(
            StreamExecutionEnvironment env,
            ParameterTool parameter,
            String streamParamKey,
            String defaultStreamName) {

        Properties kinesisConsumerConfig = new Properties();
        kinesisConsumerConfig.setProperty(AWSConfigConstants.AWS_REGION,
                parameter.get("KinesisRegion", DEFAULT_REGION_NAME));
        kinesisConsumerConfig.setProperty(AWSConfigConstants.AWS_CREDENTIALS_PROVIDER, "AUTO");

        String adaptiveReadSettingStr = parameter.get("SHARD_USE_ADAPTIVE_READS", "false");
        if (adaptiveReadSettingStr.equals("true")) {
            kinesisConsumerConfig.setProperty(ConsumerConfigConstants.SHARD_USE_ADAPTIVE_READS, "true");
        } else {
            kinesisConsumerConfig.setProperty(ConsumerConfigConstants.SHARD_GETRECORDS_INTERVAL_MILLIS,
                    parameter.get("SHARD_GETRECORDS_INTERVAL_MILLIS", "1000"));
            kinesisConsumerConfig.setProperty(ConsumerConfigConstants.SHARD_GETRECORDS_MAX,
                    parameter.get("SHARD_GETRECORDS_MAX", "10000"));
            kinesisConsumerConfig.setProperty(ConsumerConfigConstants.STREAM_INITIAL_POSITION, "LATEST");
        }

        return env.addSource(new FlinkKinesisConsumer<>(
                parameter.get(streamParamKey, defaultStreamName),
                new SimpleStringSchema(),
                kinesisConsumerConfig)).name("KinesisSource-" + streamParamKey);
    }

    @SuppressWarnings({"serial", "unchecked"})
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        DisasterRecoveryConfig drConfig = DisasterRecoveryConfig.productionDefault();
        drConfig.applyToEnvironment(env);

        ParameterTool parameter;
        if (env instanceof LocalStreamEnvironment) {
            parameter = ParameterToolUtils.fromArgsAndApplicationProperties(args);
        } else {
            Map<String, Properties> applicationProperties = KinesisAnalyticsRuntime.getApplicationProperties();
            Properties flinkProperties = applicationProperties.get("FlinkApplicationProperties");
            if (flinkProperties == null) {
                throw new RuntimeException(
                        "Unable to load FlinkApplicationProperties properties from the Kinesis Analytics Runtime.");
            }
            parameter = ParameterToolUtils.fromApplicationProperties(flinkProperties);
        }

        logParameters(parameter);

        String region = parameter.get("TimeStreamRegion", "eu-central-1");
        String databaseName = parameter.get("TimeStreamDbName", "kdaflink-multitenant");
        String tableName = parameter.get("TimeStreamTableName", "anomaly_data");
        int batchSize = Integer.parseInt(parameter.get("TimeStreamIngestBatchSize", "50"));

        TimestreamInitializer timestreamInitializer = new TimestreamInitializer(region);
        timestreamInitializer.createDatabase(databaseName);
        timestreamInitializer.createTable(databaseName, tableName);

        DataStream<String> eventStream = createKinesisSource(
                env, parameter, "InputStreamName", DEFAULT_INPUT_STREAM_NAME);

        DataStream<String> configStream = createKinesisSource(
                env, parameter, "ConfigStreamName", DEFAULT_CONFIG_STREAM_NAME);

        MultiTenantAnomalyDetectorProcess detectorProcess = new MultiTenantAnomalyDetectorProcess();
        ConfigBroadcastFunction broadcastFunction = new ConfigBroadcastFunction(detectorProcess);

        BroadcastStream<String> broadcastConfigStream = configStream.broadcast(
                ConfigBroadcastFunction.RCF_CONFIG_DESCRIPTOR,
                ConfigBroadcastFunction.RATE_CONFIG_DESCRIPTOR
        );

        SingleOutputStreamOperator<String> enrichedStream = eventStream
                .connect(broadcastConfigStream)
                .process(broadcastFunction)
                .name("ConfigBroadcastEnricher");

        SingleOutputStreamOperator<java.util.List<com.amazonaws.services.timestream.TimestreamPoint>> mainStream =
                enrichedStream
                        .process(detectorProcess)
                        .name("MultiTenantAnomalyDetector");

        MultiTenantTimestreamSink timestreamSink = new MultiTenantTimestreamSink(
                region, databaseName, tableName, batchSize
        );
        mainStream.addSink(timestreamSink).name("MultiTenantTimestreamSink");

        DataStream<AuditEvent> auditStream = mainStream.getSideOutput(AUDIT_OUTPUT_TAG);
        auditStream.addSink(new AuditLogSink()).name("AuditLogSink");

        DataStream<AnomalyResult> alertStream = mainStream.getSideOutput(ANOMALY_ALERT_TAG);
        alertStream.print().name("AnomalyAlertPrinter");

        DataStream<String> throttledStream = mainStream.getSideOutput(THROTTLED_OUTPUT_TAG);
        throttledStream.print().name("ThrottledEventPrinter");

        System.out.println(env.getExecutionPlan());

        env.execute("Multi-Tenant Industrial Anomaly Detection Platform");
    }

    private static void logParameters(ParameterTool parameter) {
        ArrayList<String> params = new ArrayList<>();
        String nl = "\n";
        params.add(nl + "=== Multi-Tenant Anomaly Detection Platform ===" + nl);
        params.add("InputStreamName: " + parameter.get("InputStreamName") + nl);
        params.add("ConfigStreamName: " + parameter.get("ConfigStreamName", DEFAULT_CONFIG_STREAM_NAME) + nl);
        params.add("TimeStreamRegion: " + parameter.get("TimeStreamRegion") + nl);
        params.add("TimeStreamDbName: " + parameter.get("TimeStreamDbName") + nl);
        params.add("TimeStreamTableName: " + parameter.get("TimeStreamTableName") + nl);
        params.add("TimeStreamIngestBatchSize: " + parameter.get("TimeStreamIngestBatchSize") + nl);
        params.add("KinesisRegion: " + parameter.get("KinesisRegion") + nl);
        params.add("DefaultRcfShingleSize: " + parameter.get("RcfShingleSize", "1") + nl);
        params.add("DefaultRcfNumberOfTrees: " + parameter.get("RcfNumberOfTrees", "50") + nl);
        params.add("DefaultRcfSampleSize: " + parameter.get("RcfSampleSize", "8192") + nl);
        logger.info("APPLICATION PARAMETERS: {}", params);
        System.out.println("APPLICATION PARAMETERS: " + nl + params);
    }
}
