/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.multitenant.sink;

import com.amazonaws.ClientConfiguration;
import com.amazonaws.services.kinesisanalytics.multitenant.idempotency.IdempotencyTracker;
import com.amazonaws.services.kinesisanalytics.multitenant.model.AuditEvent;
import com.amazonaws.services.timestream.TimestreamPoint;
import com.amazonaws.services.timestreamwrite.AmazonTimestreamWrite;
import com.amazonaws.services.timestreamwrite.AmazonTimestreamWriteClientBuilder;
import com.amazonaws.services.timestreamwrite.model.Dimension;
import com.amazonaws.services.timestreamwrite.model.RejectedRecord;
import com.amazonaws.services.timestreamwrite.model.RejectedRecordsException;
import com.amazonaws.services.timestreamwrite.model.WriteRecordsRequest;
import com.amazonaws.services.timestreamwrite.model.WriteRecordsResult;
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
import java.util.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Consumer;
import java.util.stream.Collectors;

public class MultiTenantTimestreamSink extends RichSinkFunction<List<TimestreamPoint>>
        implements CheckpointedFunction {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(MultiTenantTimestreamSink.class);
    private static final long DEFAULT_FLUSH_INTERVAL_MS = 60_000L;
    private static final int DEFAULT_MAX_RETRY = 10;
    private static final long DEFAULT_RETRY_BACKOFF_MS = 1000L;

    private final String region;
    private final String db;
    private final String table;
    private final int batchSize;
    private final long flushIntervalMs;
    private final int maxRetry;
    private final long retryBackoffMs;
    private final BlockingQueue<RecordWithIdempotencyKey> bufferedRecords;
    private final IdempotencyTracker idempotencyTracker;
    private final DeadLetterQueue deadLetterQueue;
    private transient ListState<RecordWithIdempotencyKey> checkpointedState;
    private transient AmazonTimestreamWrite writeClient;
    private long lastFlushTimestamp;
    private transient Consumer<AuditEvent> auditConsumer;

    public MultiTenantTimestreamSink(String region, String databaseName, String tableName, int batchSize) {
        this(region, databaseName, tableName, batchSize, DEFAULT_FLUSH_INTERVAL_MS,
                DEFAULT_MAX_RETRY, DEFAULT_RETRY_BACKOFF_MS, new InMemoryDeadLetterQueue());
    }

    public MultiTenantTimestreamSink(String region, String databaseName, String tableName, int batchSize,
                                     long flushIntervalMs, int maxRetry, long retryBackoffMs,
                                     DeadLetterQueue deadLetterQueue) {
        this.region = region;
        this.db = databaseName;
        this.table = tableName;
        this.batchSize = batchSize;
        this.flushIntervalMs = flushIntervalMs;
        this.maxRetry = maxRetry;
        this.retryBackoffMs = retryBackoffMs;
        this.bufferedRecords = new LinkedBlockingQueue<>();
        this.idempotencyTracker = new IdempotencyTracker(100000, 24 * 3600_000L);
        this.deadLetterQueue = deadLetterQueue;
        this.lastFlushTimestamp = System.currentTimeMillis();
    }

    public void setAuditConsumer(Consumer<AuditEvent> auditConsumer) {
        this.auditConsumer = auditConsumer;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        final ClientConfiguration clientConfiguration = new ClientConfiguration()
                .withMaxConnections(5000)
                .withRequestTimeout(20 * 1000)
                .withMaxErrorRetry(maxRetry);

        this.writeClient = AmazonTimestreamWriteClientBuilder.standard()
                .withRegion(this.region)
                .withClientConfiguration(clientConfiguration)
                .build();

        this.deadLetterQueue.open();
    }

    @Override
    public void invoke(List<TimestreamPoint> points, Context context) {
        if (points == null || points.isEmpty()) {
            return;
        }
        for (TimestreamPoint point : points) {
            String idempotencyKey = generateIdempotencyKey(point);
            if (idempotencyTracker.tryMarkProcessed(idempotencyKey)) {
                bufferedRecords.add(new RecordWithIdempotencyKey(
                        createRecord(point), idempotencyKey, point));
            } else {
                logger.debug("Skipping duplicate record: {}", idempotencyKey);
            }
        }

        if (shouldPublish()) {
            flushBufferedRecords();
        }
    }

    private String generateIdempotencyKey(TimestreamPoint point) {
        StringBuilder sb = new StringBuilder();
        sb.append(db).append(":").append(table).append(":");
        Map<String, String> dims = new TreeMap<>(point.getDimensions());
        for (Map.Entry<String, String> dim : dims.entrySet()) {
            sb.append(dim.getKey()).append("=").append(dim.getValue()).append(";");
        }
        sb.append(point.getMeasureName()).append(":")
                .append(point.getMeasureValue()).append(":")
                .append(point.getTime()).append(":")
                .append(point.getTimeUnit());
        return sb.toString();
    }

    private com.amazonaws.services.timestreamwrite.model.Record createRecord(TimestreamPoint point) {
        return new com.amazonaws.services.timestreamwrite.model.Record()
                .withDimensions(point.getDimensions().entrySet().stream()
                        .map(entry -> new Dimension()
                                .withName(entry.getKey())
                                .withValue(entry.getValue()))
                        .collect(Collectors.toList()))
                .withMeasureName(point.getMeasureName())
                .withMeasureValue(point.getMeasureValue())
                .withMeasureValueType(point.getMeasureValueType())
                .withTime(String.valueOf(point.getTime()))
                .withTimeUnit(point.getTimeUnit());
    }

    private boolean shouldPublish() {
        return bufferedRecords.size() >= batchSize
                || System.currentTimeMillis() - lastFlushTimestamp >= flushIntervalMs;
    }

    private void flushBufferedRecords() {
        if (bufferedRecords.isEmpty()) {
            return;
        }
        int totalRecords = 0;
        Map<String, Integer> tenantCounts = new HashMap<>();

        while (!bufferedRecords.isEmpty()) {
            List<RecordWithIdempotencyKey> batch = new ArrayList<>(Math.min(batchSize, bufferedRecords.size()));
            bufferedRecords.drainTo(batch, batchSize);

            List<com.amazonaws.services.timestreamwrite.model.Record> records = batch.stream()
                    .map(r -> r.record)
                    .collect(Collectors.toList());

            boolean success = writeBatchWithRetry(records, batch);
            if (success) {
                totalRecords += records.size();
                for (RecordWithIdempotencyKey r : batch) {
                    String tenantId = extractTenantId(r.originalPoint);
                    tenantCounts.merge(tenantId, 1, Integer::sum);
                }
            }
        }

        lastFlushTimestamp = System.currentTimeMillis();
        if (totalRecords > 0) {
            for (Map.Entry<String, Integer> entry : tenantCounts.entrySet()) {
                emitAudit(AuditEvent.sinkWrite(entry.getKey(), entry.getValue(), true));
            }
            logger.info("Successfully wrote {} records to Timestream", totalRecords);
        }
    }

    private boolean writeBatchWithRetry(List<com.amazonaws.services.timestreamwrite.model.Record> records,
                                        List<RecordWithIdempotencyKey> originalBatch) {
        int attempt = 0;
        List<com.amazonaws.services.timestreamwrite.model.Record> remainingRecords = new ArrayList<>(records);
        List<RecordWithIdempotencyKey> remainingOriginals = new ArrayList<>(originalBatch);

        while (attempt < maxRetry && !remainingRecords.isEmpty()) {
            try {
                WriteRecordsRequest request = new WriteRecordsRequest()
                        .withDatabaseName(this.db)
                        .withTableName(this.table)
                        .withRecords(remainingRecords);

                WriteRecordsResult result = this.writeClient.writeRecords(request);
                int statusCode = result.getSdkHttpMetadata().getHttpStatusCode();
                if (statusCode >= 200 && statusCode < 300) {
                    return true;
                }
            } catch (RejectedRecordsException e) {
                handleRejectedRecords(e, remainingOriginals);
                remainingRecords = filterRejectedRecords(e, remainingRecords, remainingOriginals);
                if (remainingRecords.isEmpty()) {
                    return true;
                }
            } catch (Exception e) {
                logger.warn("Write attempt {} failed: {}", attempt + 1, e.getMessage());
            }

            attempt++;
            if (attempt < maxRetry) {
                try {
                    long backoff = retryBackoffMs * (1L << attempt);
                    Thread.sleep(Math.min(backoff, 30_000L));
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }

        if (!remainingOriginals.isEmpty()) {
            deadLetterQueue.enqueue(remainingOriginals);
            logger.error("Failed to write {} records after {} retries, sent to DLQ",
                    remainingOriginals.size(), maxRetry);
        }
        return remainingOriginals.isEmpty();
    }

    private void handleRejectedRecords(RejectedRecordsException e, List<RecordWithIdempotencyKey> originals) {
        List<RejectedRecord> rejectedRecords = e.getRejectedRecords();
        logger.warn("Rejected Records count: {}", rejectedRecords.size());
        for (RejectedRecord rr : rejectedRecords) {
            int idx = rr.getRecordIndex();
            if (idx >= 0 && idx < originals.size()) {
                RecordWithIdempotencyKey bad = originals.get(idx);
                logger.warn("Rejected record: key={}, reason={}", bad.idempotencyKey, rr.getReason());
                deadLetterQueue.enqueueSingle(bad, rr.getReason());
            }
        }
    }

    private List<com.amazonaws.services.timestreamwrite.model.Record> filterRejectedRecords(
            RejectedRecordsException e,
            List<com.amazonaws.services.timestreamwrite.model.Record> records,
            List<RecordWithIdempotencyKey> originals) {
        Set<Integer> rejectedIndexes = new HashSet<>();
        for (RejectedRecord rr : e.getRejectedRecords()) {
            rejectedIndexes.add(rr.getRecordIndex());
        }
        List<com.amazonaws.services.timestreamwrite.model.Record> kept = new ArrayList<>();
        List<RecordWithIdempotencyKey> keptOriginals = new ArrayList<>();
        for (int i = 0; i < records.size(); i++) {
            if (!rejectedIndexes.contains(i)) {
                kept.add(records.get(i));
                keptOriginals.add(originals.get(i));
            }
        }
        originals.clear();
        originals.addAll(keptOriginals);
        return kept;
    }

    private String extractTenantId(TimestreamPoint point) {
        String tenantId = point.getDimensions().get("tenant_id");
        if (tenantId == null) {
            tenantId = point.getDimensions().getOrDefault("tenantId", "unknown");
        }
        return tenantId;
    }

    @Override
    public void close() throws Exception {
        flushBufferedRecords();
        if (writeClient != null) {
            writeClient.shutdown();
        }
        deadLetterQueue.close();
        super.close();
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        checkpointedState.clear();
        idempotencyTracker.snapshotState(context);
        for (RecordWithIdempotencyKey record : bufferedRecords) {
            checkpointedState.add(record);
        }
        logger.debug("Snapshot sink state: {} buffered records", bufferedRecords.size());
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        ListStateDescriptor<RecordWithIdempotencyKey> descriptor = new ListStateDescriptor<>(
                "multi-tenant-timestream-buffered-records",
                RecordWithIdempotencyKey.class
        );
        checkpointedState = context.getOperatorStateStore().getListState(descriptor);
        idempotencyTracker.initializeState(context);

        if (context.isRestored()) {
            for (RecordWithIdempotencyKey record : checkpointedState.get()) {
                bufferedRecords.add(record);
            }
            logger.info("Restored sink state: {} buffered records", bufferedRecords.size());
        }
    }

    private void emitAudit(AuditEvent event) {
        if (auditConsumer != null) {
            try {
                auditConsumer.accept(event);
            } catch (Exception e) {
                logger.error("Failed to emit audit event", e);
            }
        }
    }

    public static class RecordWithIdempotencyKey implements Serializable {
        private static final long serialVersionUID = 1L;
        public com.amazonaws.services.timestreamwrite.model.Record record;
        public String idempotencyKey;
        public TimestreamPoint originalPoint;

        public RecordWithIdempotencyKey() {
        }

        public RecordWithIdempotencyKey(com.amazonaws.services.timestreamwrite.model.Record record,
                                        String idempotencyKey, TimestreamPoint originalPoint) {
            this.record = record;
            this.idempotencyKey = idempotencyKey;
            this.originalPoint = originalPoint;
        }
    }

    public interface DeadLetterQueue extends Serializable {
        void open() throws Exception;
        void enqueue(List<RecordWithIdempotencyKey> records);
        void enqueueSingle(RecordWithIdempotencyKey record, String reason);
        void close() throws Exception;
    }

    public static class InMemoryDeadLetterQueue implements DeadLetterQueue {
        private static final long serialVersionUID = 1L;
        private static final Logger dlqLogger = LoggerFactory.getLogger("DLQ_LOGGER");
        private final BlockingQueue<DLQEntry> queue = new LinkedBlockingQueue<>(10000);

        @Override
        public void open() {
        }

        @Override
        public void enqueue(List<RecordWithIdempotencyKey> records) {
            for (RecordWithIdempotencyKey r : records) {
                enqueueSingle(r, "max_retries_exceeded");
            }
        }

        @Override
        public void enqueueSingle(RecordWithIdempotencyKey record, String reason) {
            DLQEntry entry = new DLQEntry(record, reason, System.currentTimeMillis());
            if (!queue.offer(entry)) {
                dlqLogger.error("DLQ full, dropping: key={}, reason={}", record.idempotencyKey, reason);
            } else {
                dlqLogger.warn("DLQ entry: key={}, reason={}, ts={}",
                        record.idempotencyKey, reason, entry.timestamp);
            }
        }

        @Override
        public void close() {
            dlqLogger.info("DLQ final size: {}", queue.size());
        }

        public static class DLQEntry implements Serializable {
            private static final long serialVersionUID = 1L;
            public RecordWithIdempotencyKey record;
            public String reason;
            public long timestamp;

            public DLQEntry() {
            }

            public DLQEntry(RecordWithIdempotencyKey record, String reason, long timestamp) {
                this.record = record;
                this.reason = reason;
                this.timestamp = timestamp;
            }
        }
    }
}
