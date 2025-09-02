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

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.List;
import java.util.Collections;
import java.util.stream.Collectors;
import java.util.function.Supplier;
import java.util.concurrent.atomic.AtomicBoolean;

public class MirrorSourceTaskConfig extends MirrorSourceConfig {

    private static final Logger log = LoggerFactory.getLogger(MirrorSourceTaskConfig.class);
    private static final String TASK_TOPIC_PARTITIONS_DOC = "Topic-partitions assigned to this task to replicate.";
    
    // KIP-971: Lag reporting configuration
    public static final String LAG_REPORTING_ENABLED = "lag.reporting.enabled";
    private static final String LAG_REPORTING_ENABLED_DOC = "Whether to enable enhanced lag reporting using true end offsets from source cluster. " +
            "When enabled, provides accurate replication lag metrics by fetching end offsets directly from source cluster.";
    private static final boolean LAG_REPORTING_ENABLED_DEFAULT = false;
    
    // KIP-971: Dedicated consumer for lag reporting to avoid thread safety issues
    private volatile KafkaConsumer<byte[], byte[]> lagReportingConsumer;
    private final AtomicBoolean lagConsumerClosed = new AtomicBoolean(false);

    public MirrorSourceTaskConfig(Map<String, String> props) {
        super(TASK_CONFIG_DEF, props);
    }

    Set<TopicPartition> taskTopicPartitions() {
        List<String> fields = getList(TASK_TOPIC_PARTITIONS);
        if (fields == null || fields.isEmpty()) {
            return Collections.emptySet();
        }
        return fields.stream()
            .map(MirrorUtils::decodeTopicPartition)
            .collect(Collectors.toSet());
    }
    
    /**
     * KIP-971: Check if lag reporting is enabled in configuration.
     * @return true if lag reporting is enabled, false otherwise
     */
    boolean isLagReportingEnabled() {
        return getBoolean(LAG_REPORTING_ENABLED);
    }

    MirrorSourceMetrics metrics() {
        MirrorSourceMetrics metrics = new MirrorSourceMetrics(this);
        metricsReporters().forEach(metrics::addReporter);
        return metrics;
    }
    
    /**
     * KIP-971: Create metrics with lag reporting enabled using dedicated consumer.
     * This method creates a MirrorSourceMetrics instance that can report replication lag
     * using the true end offsets from the source cluster via a dedicated consumer.
     * 
     * @param mainConsumer the main replication consumer (used for partition assignment reference)
     * @return MirrorSourceMetrics instance with lag reporting enabled
     */
    MirrorSourceMetrics metricsWithLagReporting(KafkaConsumer<byte[], byte[]> mainConsumer) {
        log.info("KIP-971: Creating MirrorSourceMetrics with lag reporting enabled for source cluster: {}", 
                 sourceClusterAlias());
        
        // Create dedicated consumer for lag reporting to avoid thread safety issues
        this.lagReportingConsumer = createDedicatedLagReportingConsumer();
        
        // Create a supplier that fetches end offsets using the dedicated consumer
        Supplier<Map<TopicPartition, Long>> endOffsetSupplier = () -> {
            try {
                // Check if consumer is still active
                if (lagConsumerClosed.get() || lagReportingConsumer == null) {
                    log.debug("KIP-971: Lag reporting consumer is closed, returning empty map");
                    return Collections.emptyMap();
                }
                
                // Use main consumer's assignment to know which partitions to check
                Set<TopicPartition> assignedPartitions = mainConsumer.assignment();
                if (assignedPartitions.isEmpty()) {
                    log.debug("KIP-971: No assigned partitions for end offset fetch");
                    return Collections.emptyMap();
                }
                
                log.trace("KIP-971: Fetching end offsets for {} assigned partitions with 10s timeout using dedicated consumer", 
                         assignedPartitions.size());
                long startTime = System.currentTimeMillis();
                
                // Use dedicated consumer for thread-safe end offset fetching
                Map<TopicPartition, Long> result = lagReportingConsumer.endOffsets(
                    assignedPartitions, 
                    Duration.ofSeconds(10)  // 10 second timeout for async calls
                );
                
                long duration = System.currentTimeMillis() - startTime;
                log.trace("KIP-971: Fetched {} end offsets in {}ms using dedicated consumer", result.size(), duration);
                return result;
                
            } catch (org.apache.kafka.common.errors.TimeoutException e) {
                log.warn("KIP-971: End offset fetch timed out after 10s using dedicated consumer, returning empty map");
                return Collections.emptyMap();
            } catch (Exception e) {
                log.error("KIP-971: Failed to fetch end offsets using dedicated consumer: {}", e.getMessage());
                return Collections.emptyMap();
            }
        };
        
        MirrorSourceMetrics metrics = new MirrorSourceMetrics(this, endOffsetSupplier);
        metricsReporters().forEach(metrics::addReporter);
        
        log.debug("KIP-971: MirrorSourceMetrics with lag reporting created successfully for {} partitions using dedicated consumer", 
                 taskTopicPartitions().size());
        
        return metrics;
    }
    
    /**
     * KIP-971: Creates a dedicated KafkaConsumer specifically for lag reporting.
     * This consumer is isolated from the main replication consumer to avoid thread safety issues.
     * 
     * @return dedicated KafkaConsumer for lag reporting
     */
    private KafkaConsumer<byte[], byte[]> createDedicatedLagReportingConsumer() {
        log.info("KIP-971: Creating dedicated consumer for lag reporting");
        
        try {
            // Use the same source consumer configuration but with a unique role
            Map<String, Object> consumerConfig = sourceConsumerConfig("lag-reporting-consumer");
            
            // Create the dedicated consumer using MirrorUtils
            KafkaConsumer<byte[], byte[]> consumer = MirrorUtils.newConsumer(consumerConfig);
            
            log.info("KIP-971: Dedicated lag reporting consumer created successfully");
            return consumer;
            
        } catch (Exception e) {
            log.error("KIP-971: Failed to create dedicated lag reporting consumer: {}", e.getMessage());
            throw new RuntimeException("Failed to create dedicated lag reporting consumer", e);
        }
    }
    
    /**
     * KIP-971: Closes the dedicated lag reporting consumer.
     * Should be called when the task is stopped to clean up resources.
     */
    public void closeLagReportingConsumer() {
        if (lagReportingConsumer != null && lagConsumerClosed.compareAndSet(false, true)) {
            log.info("KIP-971: Closing dedicated lag reporting consumer");
            try {
                lagReportingConsumer.close(Duration.ofSeconds(5));
                log.debug("KIP-971: Dedicated lag reporting consumer closed successfully");
            } catch (Exception e) {
                log.warn("KIP-971: Error closing dedicated lag reporting consumer: {}", e.getMessage());
            } finally {
                lagReportingConsumer = null;
            }
        }
    }

    @Override
    String entityLabel() {
        return super.entityLabel() + "-" + (getInt(TASK_INDEX) == null ? "?" : getInt(TASK_INDEX));
    }
 
    protected static final ConfigDef TASK_CONFIG_DEF = new ConfigDef(CONNECTOR_CONFIG_DEF)
        .define(
            TASK_TOPIC_PARTITIONS,
            ConfigDef.Type.LIST,
            null,
            ConfigDef.Importance.LOW,
            TASK_TOPIC_PARTITIONS_DOC)
        .define(TASK_INDEX,
                ConfigDef.Type.INT,
                null,
                ConfigDef.Importance.LOW,
                "The index of the task")
        .define(
            LAG_REPORTING_ENABLED,
            ConfigDef.Type.BOOLEAN,
            LAG_REPORTING_ENABLED_DEFAULT,
            ConfigDef.Importance.MEDIUM,
            LAG_REPORTING_ENABLED_DOC);
}
