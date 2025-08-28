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

import java.util.Map;
import java.util.Set;
import java.util.List;
import java.util.Collections;
import java.util.stream.Collectors;
import java.util.function.Supplier;

public class MirrorSourceTaskConfig extends MirrorSourceConfig {

    private static final Logger log = LoggerFactory.getLogger(MirrorSourceTaskConfig.class);
    private static final String TASK_TOPIC_PARTITIONS_DOC = "Topic-partitions assigned to this task to replicate.";
    
    // KIP-971: Lag reporting configuration
    public static final String LAG_REPORTING_ENABLED = "lag.reporting.enabled";
    private static final String LAG_REPORTING_ENABLED_DOC = "Whether to enable enhanced lag reporting using true end offsets from source cluster. " +
            "When enabled, provides accurate replication lag metrics by fetching end offsets directly from source cluster.";
    private static final boolean LAG_REPORTING_ENABLED_DEFAULT = false;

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
     * KIP-971: Create metrics with lag reporting enabled.
     * This method creates a MirrorSourceMetrics instance that can report replication lag
     * using the true end offsets from the source cluster.
     * 
     * @param consumer the source cluster consumer used to fetch end offsets
     * @return MirrorSourceMetrics instance with lag reporting enabled
     */
    MirrorSourceMetrics metricsWithLagReporting(KafkaConsumer<byte[], byte[]> consumer) {
        log.info("KIP-971: Creating MirrorSourceMetrics with lag reporting enabled for source cluster: {}", 
                 sourceClusterAlias());
        
        // Create a supplier that fetches end offsets for all assigned partitions
        Supplier<Map<TopicPartition, Long>> endOffsetSupplier = () -> {
            Set<TopicPartition> assignedPartitions = consumer.assignment();
            if (assignedPartitions.isEmpty()) {
                log.debug("KIP-971: No assigned partitions for end offset fetch");
                return Collections.emptyMap();
            }
            log.trace("KIP-971: Fetching end offsets for {} assigned partitions", assignedPartitions.size());
            return consumer.endOffsets(assignedPartitions);
        };
        
        MirrorSourceMetrics metrics = new MirrorSourceMetrics(this, endOffsetSupplier);
        metricsReporters().forEach(metrics::addReporter);
        
        log.debug("KIP-971: MirrorSourceMetrics with lag reporting created successfully for {} partitions", 
                 taskTopicPartitions().size());
        
        return metrics;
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
