/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.connect.mirror;

import org.apache.kafka.common.MetricNameTemplate;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.MetricsReporter;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.metrics.stats.Avg;
import org.apache.kafka.common.metrics.stats.Max;
import org.apache.kafka.common.metrics.stats.Meter;
import org.apache.kafka.common.metrics.stats.Min;
import org.apache.kafka.common.metrics.stats.Value;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Metrics for replicated topic-partitions */
class MirrorSourceMetrics implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(MirrorSourceMetrics.class);
    private static final String SOURCE_CONNECTOR_GROUP = MirrorSourceConnector.class.getSimpleName();

    private final MetricNameTemplate recordCount;
    private final MetricNameTemplate recordRate;
    private final MetricNameTemplate recordAge;
    private final MetricNameTemplate recordAgeMax;
    private final MetricNameTemplate recordAgeMin;
    private final MetricNameTemplate recordAgeAvg;
    private final MetricNameTemplate byteCount;
    private final MetricNameTemplate byteRate;
    private final MetricNameTemplate replicationLatency;
    private final MetricNameTemplate replicationLatencyMax;
    private final MetricNameTemplate replicationLatencyMin;
    private final MetricNameTemplate replicationLatencyAvg;
    private final MetricNameTemplate replicationRecordLag;
    private final MetricNameTemplate replicationRecordLagMax;
    private final MetricNameTemplate replicationRecordLagMin;
    private final MetricNameTemplate replicationRecordLagAvg;

    private final Metrics metrics;
    private final Map<TopicPartition, PartitionMetrics> partitionMetrics;
    private final String source;
    private final String target;
    private final boolean addSourceAlias;
    
    // KIP-971: Lag reporting functionality
    private final Supplier<Map<TopicPartition, Long>> endOffsetSupplier;
    private final Map<TopicPartition, Long> lastReplicatedOffsets;
    private volatile long lastEndOffsetFetchTime = 0L;
    private volatile Map<TopicPartition, Long> cachedEndOffsets = new ConcurrentHashMap<>();
    private final long cacheExpiryMs;
    
    // KIP-971: Asynchronous lag reporting infrastructure
    private final ExecutorService lagReportingExecutor;
    private volatile CompletableFuture<Void> lastLagReportingTask;
    private final AtomicLong asyncTasksScheduled = new AtomicLong(0);
    private final AtomicLong asyncTasksCompleted = new AtomicLong(0);
    private final AtomicLong asyncTasksCancelled = new AtomicLong(0);

    MirrorSourceMetrics(MirrorSourceTaskConfig taskConfig) {
        this(taskConfig, null);
    }
    
    // KIP-971: Constructor with lag reporting capability
    MirrorSourceMetrics(MirrorSourceTaskConfig taskConfig, Supplier<Map<TopicPartition, Long>> endOffsetSupplier) {
        this.target = taskConfig.targetClusterAlias();
        this.source = taskConfig.sourceClusterAlias();
        this.addSourceAlias = taskConfig.addSourceAliasToMetrics();
        this.metrics = new Metrics();
        this.endOffsetSupplier = endOffsetSupplier;
        this.lastReplicatedOffsets = endOffsetSupplier != null ? new ConcurrentHashMap<>() : null;
        this.cacheExpiryMs = 30000L; // 30 seconds - balanced for fast replication and performance
        
        // KIP-971: Initialize async executor for lag reporting
        if (endOffsetSupplier != null) {
            this.lagReportingExecutor = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "kip971-lag-reporting-" + source + "-" + target);
                t.setDaemon(true);
                t.setPriority(Thread.NORM_PRIORITY - 1); // Slightly lower priority
                return t;
            });
            this.lastLagReportingTask = null;
            log.info("KIP-971: Async lag reporting executor initialized for {}->{}", source, target);
            log.info("KIP-971 lag reporting enabled for MirrorSourceMetrics: source={}, target={}, cacheExpiryMs={}", 
                     source, target, cacheExpiryMs);
        } else {
            this.lagReportingExecutor = null;
            this.lastLagReportingTask = null;
            log.debug("MirrorSourceMetrics created without lag reporting: source={}, target={}", source, target);
        }

        Set<String> partitionTags = new HashSet<>(addSourceAlias
                ? Arrays.asList("source", "target", "topic", "partition")
                : Arrays.asList("target", "topic", "partition"));

        recordCount = new MetricNameTemplate(
                "record-count", SOURCE_CONNECTOR_GROUP,
                "Number of source records replicated to the target cluster.", partitionTags);
        recordRate = new MetricNameTemplate(
                "record-rate", SOURCE_CONNECTOR_GROUP,
                "Average number of source records replicated to the target cluster per second.", partitionTags);
        recordAge = new MetricNameTemplate(
                "record-age-ms", SOURCE_CONNECTOR_GROUP,
                "The age of incoming source records when replicated to the target cluster.", partitionTags);
        recordAgeMax = new MetricNameTemplate(
                "record-age-ms-max", SOURCE_CONNECTOR_GROUP,
                "The max age of incoming source records when replicated to the target cluster.", partitionTags);
        recordAgeMin = new MetricNameTemplate(
                "record-age-ms-min", SOURCE_CONNECTOR_GROUP,
                "The min age of incoming source records when replicated to the target cluster.", partitionTags);
        recordAgeAvg = new MetricNameTemplate(
                "record-age-ms-avg", SOURCE_CONNECTOR_GROUP,
                "The average age of incoming source records when replicated to the target cluster.", partitionTags);
        byteCount = new MetricNameTemplate(
                "byte-count", SOURCE_CONNECTOR_GROUP,
                "Number of bytes replicated to the target cluster.", partitionTags);
        byteRate = new MetricNameTemplate(
                "byte-rate", SOURCE_CONNECTOR_GROUP,
                "Average number of bytes replicated per second.", partitionTags);
        replicationLatency = new MetricNameTemplate(
                "replication-latency-ms", SOURCE_CONNECTOR_GROUP,
                "Time it takes records to replicate from source to target cluster.", partitionTags);
        replicationLatencyMax = new MetricNameTemplate(
                "replication-latency-ms-max", SOURCE_CONNECTOR_GROUP,
                "Max time it takes records to replicate from source to target cluster.", partitionTags);
        replicationLatencyMin = new MetricNameTemplate(
                "replication-latency-ms-min", SOURCE_CONNECTOR_GROUP,
                "Min time it takes records to replicate from source to target cluster.", partitionTags);
        replicationLatencyAvg = new MetricNameTemplate(
                "replication-latency-ms-avg", SOURCE_CONNECTOR_GROUP,
                "Average time it takes records to replicate from source to target cluster.", partitionTags);
        
        // KIP-971: Replication lag metrics
        replicationRecordLag = new MetricNameTemplate(
                "replication-record-lag", SOURCE_CONNECTOR_GROUP,
                "The lag in number of records between source and target cluster.", partitionTags);
        replicationRecordLagMax = new MetricNameTemplate(
                "replication-record-lag-max", SOURCE_CONNECTOR_GROUP,
                "The max lag in number of records between source and target cluster.", partitionTags);
        replicationRecordLagMin = new MetricNameTemplate(
                "replication-record-lag-min", SOURCE_CONNECTOR_GROUP,
                "The min lag in number of records between source and target cluster.", partitionTags);
        replicationRecordLagAvg = new MetricNameTemplate(
                "replication-record-lag-avg", SOURCE_CONNECTOR_GROUP,
                "The average lag in number of records between source and target cluster.", partitionTags);

        // for side-effect
        metrics.sensor("record-count");
        metrics.sensor("byte-rate");
        metrics.sensor("record-age");
        metrics.sensor("replication-latency");
        if (isLagReportingEnabled()) {
            metrics.sensor("replication-record-lag");
        }

        ReplicationPolicy replicationPolicy = taskConfig.replicationPolicy();
        partitionMetrics = taskConfig.taskTopicPartitions().stream()
            .map(x -> new TopicPartition(replicationPolicy.formatRemoteTopic(source, x.topic()), x.partition()))
            .collect(Collectors.toMap(x -> x, PartitionMetrics::new));

    }

    @Override
    public void close() {
        // KIP-971: Shutdown async executor gracefully
        if (lagReportingExecutor != null) {
            log.info("KIP-971: Shutting down lag reporting executor for {}->{}", source, target);
            
            // Cancel any running task
            if (lastLagReportingTask != null && !lastLagReportingTask.isDone()) {
                lastLagReportingTask.cancel(true);
                log.debug("KIP-971: Cancelled running lag reporting task during shutdown");
            }
            
            // Shutdown executor
            lagReportingExecutor.shutdown();
            try {
                if (!lagReportingExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                    lagReportingExecutor.shutdownNow();
                    log.warn("KIP-971: Forced shutdown of lag reporting executor after timeout");
                } else {
                    log.debug("KIP-971: Lag reporting executor shutdown completed gracefully");
                }
            } catch (InterruptedException e) {
                lagReportingExecutor.shutdownNow();
                Thread.currentThread().interrupt();
                log.warn("KIP-971: Lag reporting executor shutdown interrupted");
            }
            
            log.info("KIP-971: Final async stats - Scheduled: {}, Completed: {}, Cancelled: {}", 
                     asyncTasksScheduled.get(), asyncTasksCompleted.get(), asyncTasksCancelled.get());
        }
        
        metrics.close();
    }

    void countRecord(TopicPartition topicPartition) {
        partitionMetrics.get(topicPartition).recordSensor.record();
    }

    void recordAge(TopicPartition topicPartition, long ageMillis) {
        partitionMetrics.get(topicPartition).recordAgeSensor.record((double) ageMillis);
    }

    void replicationLatency(TopicPartition topicPartition, long millis) {
        partitionMetrics.get(topicPartition).replicationLatencySensor.record((double) millis);
    }

    void recordBytes(TopicPartition topicPartition, long bytes) {
        partitionMetrics.get(topicPartition).byteSensor.record((double) bytes);
    }

    void addReporter(MetricsReporter reporter) {
        metrics.addReporter(reporter);
    }
    
    // KIP-971: Lag reporting methods
    
    /**
     * Check if lag reporting is enabled for this metrics instance.
     * @return true if lag reporting is enabled, false otherwise
     */
    boolean isLagReportingEnabled() {
        return endOffsetSupplier != null;
    }
    
    /**
     * KIP-971: Report replication offset lag asynchronously to avoid blocking poll()
     * This method schedules lag calculation in background thread and returns immediately
     * 
     * @param records the consumer records polled from source cluster
     */
    void reportReplicationOffsetLag(ConsumerRecords<byte[], byte[]> records) {
        if (!isLagReportingEnabled() || lagReportingExecutor == null) {
            return;
        }
        
        Set<TopicPartition> partitions = records.partitions();
        if (partitions.isEmpty()) {
            return;
        }
        
        // Cancel previous task if still running to avoid backlog
        if (lastLagReportingTask != null && !lastLagReportingTask.isDone()) {
            boolean cancelled = lastLagReportingTask.cancel(false);
            if (cancelled) {
                asyncTasksCancelled.incrementAndGet();
                log.trace("KIP-971: Cancelled previous lag reporting task to avoid backlog");
            }
        }
        
        // Schedule async lag reporting - returns immediately
        long taskId = asyncTasksScheduled.incrementAndGet();
        lastLagReportingTask = CompletableFuture.runAsync(() -> {
            try {
                reportLagAsync(partitions, taskId);
            } catch (Exception e) {
                log.warn("KIP-971: Error in async lag reporting task {}: {}", taskId, e.getMessage());
            }
        }, lagReportingExecutor);
        
        log.trace("KIP-971: Scheduled async lag reporting task {} for {} partitions", taskId, partitions.size());
    }
    
    /**
     * Update the replicated offset for a partition.
     * This is called when a record is successfully replicated to the target cluster.
     * 
     * @param partition the topic partition
     * @param offset the offset that was successfully replicated
     */
    void updateReplicatedOffset(TopicPartition partition, long offset) {
        if (!isLagReportingEnabled()) {
            return;
        }
        
        Long previousOffset = lastReplicatedOffsets.put(partition, offset);
        
        if (log.isTraceEnabled()) {
            log.trace("KIP-971: Updated replicated offset for {}: {} -> {}", 
                     partition, previousOffset, offset);
        } else if (log.isDebugEnabled() && previousOffset == null) {
            log.debug("KIP-971: First replicated offset for {}: {}", partition, offset);
        }
    }
    
    /**
     * KIP-971: Actual lag calculation performed asynchronously
     */
    private void reportLagAsync(Set<TopicPartition> partitions, long taskId) {
        log.debug("KIP-971: Starting async lag calculation task {} for {} partitions", taskId, partitions.size());
        long startTime = System.currentTimeMillis();
        
        try {
            // This is where the potentially slow network call happens - but now it's async!
            Map<TopicPartition, Long> endOffsets = getCachedEndOffsetsAsync(partitions);
            
            int partitionsWithLag = 0;
            int staleCacheDetected = 0;
            long totalLag = 0;
            boolean needsCacheRefresh = false;
            
            for (TopicPartition partition : partitions) {
                Long endOffset = endOffsets.get(partition);
                Long lastReplicatedOffset = lastReplicatedOffsets.getOrDefault(partition, 0L);
                
                if (endOffset != null) {
                    long lag = endOffset - lastReplicatedOffset;
                    
                    // Detect stale cache: negative lag indicates cached endOffset is older than replicated offset
                    if (lag < 0) {
                        staleCacheDetected++;
                        needsCacheRefresh = true;
                        log.debug("KIP-971: Stale cache detected for {}: endOffset={}, lastReplicated={}, lag={} (forcing cache refresh)", 
                                 partition, endOffset, lastReplicatedOffset, lag);
                        // Record lag as 0 instead of negative to avoid metric confusion
                        lag = 0;
                    } else if (lag > 0) {
                        partitionsWithLag++;
                        totalLag += lag;
                    }
                    
                    // Update metrics (always record, even if lag is 0)
                    PartitionMetrics partitionMetrics = this.partitionMetrics.get(partition);
                    if (partitionMetrics != null && partitionMetrics.replicationLagSensor != null) {
                        partitionMetrics.replicationLagSensor.record((double) lag);
                    }
                    
                    log.trace("KIP-971: Async lag report for {}: endOffset={}, lastReplicated={}, lag={}", 
                             partition, endOffset, lastReplicatedOffset, lag);
                }
            }
            
            // Force cache refresh if stale cache detected
            if (needsCacheRefresh) {
                synchronized (this) {
                    lastEndOffsetFetchTime = 0L; // Force cache invalidation
                    log.info("KIP-971: Cache invalidated due to {} stale cache detections - will refresh on next access", 
                             staleCacheDetected);
                }
            }
            
            long duration = System.currentTimeMillis() - startTime;
            asyncTasksCompleted.incrementAndGet();
            
            if (staleCacheDetected > 0) {
                log.warn("KIP-971: Completed async lag task {} in {}ms: {} partitions, {} with lag>0, {} stale cache detected, total lag: {}", 
                        taskId, duration, partitions.size(), partitionsWithLag, staleCacheDetected, totalLag);
            } else {
                log.debug("KIP-971: Completed async lag task {} in {}ms: {} partitions, {} with lag>0, total lag: {}", 
                         taskId, duration, partitions.size(), partitionsWithLag, totalLag);
            }
                     
            // Log periodic stats for monitoring
            if (asyncTasksCompleted.get() % 50 == 0) {
                log.info("KIP-971: Async stats - Scheduled: {}, Completed: {}, Cancelled: {}", 
                         asyncTasksScheduled.get(), asyncTasksCompleted.get(), asyncTasksCancelled.get());
            }
                     
        } catch (Exception e) {
            long duration = System.currentTimeMillis() - startTime;
            log.warn("KIP-971: Async lag task {} failed after {}ms: {}", taskId, duration, e.getMessage());
        }
    }

    /**
     * KIP-971: Enhanced cached end offsets with async-optimized error handling
     */
    private Map<TopicPartition, Long> getCachedEndOffsetsAsync(Set<TopicPartition> partitions) {
        long currentTime = System.currentTimeMillis();
        long cacheAge = currentTime - lastEndOffsetFetchTime;
        
        // Check if cache is still valid
        if (cacheAge < cacheExpiryMs && lastEndOffsetFetchTime > 0 && cachedEndOffsets.keySet().containsAll(partitions)) {
            log.trace("KIP-971: Using cached end offsets (age: {}ms) for {} partitions", 
                     cacheAge, partitions.size());
            return cachedEndOffsets;
        }
        
        // For async execution, use longer timeout and better error handling
        String reason = (lastEndOffsetFetchTime == 0) ? "cache invalidated" : "cache expired";
        log.debug("KIP-971: Fetching fresh end offsets asynchronously for {} partitions ({}: age {}ms)", 
                 partitions.size(), reason, cacheAge);
        
        long startTime = System.currentTimeMillis();
        try {
            // This is the network call that was blocking - but now it's in background thread
            Map<TopicPartition, Long> freshEndOffsets = endOffsetSupplier.get();
            
            // Update cache with thread safety
            synchronized (this) {
                cachedEndOffsets.putAll(freshEndOffsets);
                lastEndOffsetFetchTime = currentTime;
            }
            
            long fetchTime = System.currentTimeMillis() - startTime;
            log.debug("KIP-971: Fetched end offsets asynchronously in {}ms for {} partitions", 
                     fetchTime, freshEndOffsets.size());
            
            return freshEndOffsets;
            
        } catch (Exception e) {
            long fetchTime = System.currentTimeMillis() - startTime;
            log.warn("KIP-971: Async end offset fetch failed after {}ms, using cached values: {}", 
                    fetchTime, e.getMessage());
            
            // Return cached values on error - better than no metrics
            synchronized (this) {
                return new HashMap<>(cachedEndOffsets);
            }
        }
    }
    
    private class PartitionMetrics {
        private final Sensor recordSensor;
        private final Sensor byteSensor;
        private final Sensor recordAgeSensor;
        private final Sensor replicationLatencySensor;
        private final Sensor replicationLagSensor; // KIP-971

        PartitionMetrics(TopicPartition topicPartition) {
            String prefix = topicPartition.topic() + "-" + topicPartition.partition() + "-";

            Map<String, String> tags = new LinkedHashMap<>();
            if (addSourceAlias) tags.put("source", source);
            tags.put("target", target); 
            tags.put("topic", topicPartition.topic());
            tags.put("partition", Integer.toString(topicPartition.partition()));

            recordSensor = metrics.sensor(prefix + "records-sent");
            recordSensor.add(new Meter(metrics.metricInstance(recordRate, tags), metrics.metricInstance(recordCount, tags)));

            byteSensor = metrics.sensor(prefix + "bytes-sent");
            byteSensor.add(new Meter(metrics.metricInstance(byteRate, tags), metrics.metricInstance(byteCount, tags)));

            recordAgeSensor = metrics.sensor(prefix + "record-age");
            recordAgeSensor.add(metrics.metricInstance(recordAge, tags), new Value());
            recordAgeSensor.add(metrics.metricInstance(recordAgeMax, tags), new Max());
            recordAgeSensor.add(metrics.metricInstance(recordAgeMin, tags), new Min());
            recordAgeSensor.add(metrics.metricInstance(recordAgeAvg, tags), new Avg());

            replicationLatencySensor = metrics.sensor(prefix + "replication-latency");
            replicationLatencySensor.add(metrics.metricInstance(replicationLatency, tags), new Value());
            replicationLatencySensor.add(metrics.metricInstance(replicationLatencyMax, tags), new Max());
            replicationLatencySensor.add(metrics.metricInstance(replicationLatencyMin, tags), new Min());
            replicationLatencySensor.add(metrics.metricInstance(replicationLatencyAvg, tags), new Avg());
            
            // KIP-971: Initialize replication lag sensor if lag reporting is enabled
            if (isLagReportingEnabled()) {
                replicationLagSensor = metrics.sensor(prefix + "replication-lag");
                replicationLagSensor.add(metrics.metricInstance(replicationRecordLag, tags), new Value());
                replicationLagSensor.add(metrics.metricInstance(replicationRecordLagMax, tags), new Max());
                replicationLagSensor.add(metrics.metricInstance(replicationRecordLagMin, tags), new Min());
                replicationLagSensor.add(metrics.metricInstance(replicationRecordLagAvg, tags), new Avg());
            } else {
                replicationLagSensor = null;
            }
        }
    }
}
