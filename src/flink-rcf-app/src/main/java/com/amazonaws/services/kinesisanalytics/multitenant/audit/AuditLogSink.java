/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.audit;

import com.amazonaws.services.kinesisanalytics.multitenant.model.AuditEvent;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class AuditLogSink extends RichSinkFunction<AuditEvent> implements CheckpointedFunction {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(AuditLogSink.class);
    private static final int DEFAULT_BATCH_SIZE = 100;
    private static final long DEFAULT_FLUSH_INTERVAL_MS = 10_000L;

    private final int batchSize;
    private final long flushIntervalMs;
    private final BlockingQueue<AuditEvent> bufferedAudits;
    private transient ListState<AuditEvent> checkpointedState;
    private long lastFlushTimestamp;
    private final AuditWriter auditWriter;

    public AuditLogSink() {
        this(DEFAULT_BATCH_SIZE, DEFAULT_FLUSH_INTERVAL_MS, new Slf4jAuditWriter());
    }

    public AuditLogSink(int batchSize, long flushIntervalMs, AuditWriter auditWriter) {
        this.batchSize = batchSize;
        this.flushIntervalMs = flushIntervalMs;
        this.bufferedAudits = new LinkedBlockingQueue<>();
        this.lastFlushTimestamp = System.currentTimeMillis();
        this.auditWriter = auditWriter;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        auditWriter.open();
    }

    @Override
    public void invoke(AuditEvent event, Context context) throws Exception {
        bufferedAudits.add(event);
        if (shouldFlush()) {
            flush();
        }
    }

    private boolean shouldFlush() {
        return bufferedAudits.size() >= batchSize
                || System.currentTimeMillis() - lastFlushTimestamp >= flushIntervalMs;
    }

    private void flush() {
        if (bufferedAudits.isEmpty()) {
            return;
        }
        List<AuditEvent> batch = new ArrayList<>(Math.min(batchSize, bufferedAudits.size()));
        bufferedAudits.drainTo(batch, batchSize);

        try {
            auditWriter.write(batch);
            logger.debug("Flushed {} audit events", batch.size());
        } catch (Exception e) {
            logger.error("Failed to write audit events, re-buffering", e);
            bufferedAudits.addAll(batch);
        }
        lastFlushTimestamp = System.currentTimeMillis();
    }

    @Override
    public void close() throws Exception {
        flush();
        auditWriter.close();
        super.close();
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        checkpointedState.clear();
        for (AuditEvent event : bufferedAudits) {
            checkpointedState.add(event);
        }
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        ListStateDescriptor<AuditEvent> descriptor = new ListStateDescriptor<>(
                "audit-buffered-events",
                AuditEvent.class
        );
        checkpointedState = context.getOperatorStateStore().getListState(descriptor);

        if (context.isRestored()) {
            for (AuditEvent event : checkpointedState.get()) {
                bufferedAudits.add(event);
            }
            logger.info("Restored {} buffered audit events", bufferedAudits.size());
        }
    }

    public interface AuditWriter extends Serializable {
        void open() throws Exception;
        void write(List<AuditEvent> events) throws Exception;
        void close() throws Exception;
    }

    public static class Slf4jAuditWriter implements AuditWriter {
        private static final long serialVersionUID = 1L;
        private static final Logger auditLogger = LoggerFactory.getLogger("AUDIT_LOGGER");

        @Override
        public void open() {
        }

        @Override
        public void write(List<AuditEvent> events) {
            for (AuditEvent event : events) {
                auditLogger.info("[AUDIT] type={}, tenant={}, success={}, detail={}",
                        event.getAuditType(),
                        event.getTenantId(),
                        event.isSuccess(),
                        event.getDetail()
                );
            }
        }

        @Override
        public void close() {
        }
    }
}
