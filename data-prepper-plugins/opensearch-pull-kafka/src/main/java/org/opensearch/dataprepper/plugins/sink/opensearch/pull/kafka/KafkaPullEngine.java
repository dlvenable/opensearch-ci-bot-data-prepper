/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.sink.opensearch.pull.kafka;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.opensearch.dataprepper.model.annotations.DataPrepperPlugin;
import org.opensearch.dataprepper.model.annotations.DataPrepperPluginConstructor;
import org.opensearch.dataprepper.plugins.sink.opensearch.PullEngine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

@DataPrepperPlugin(name = "kafka", pluginType = PullEngine.class, pluginConfigurationType = KafkaPullEngineConfig.class)
public class KafkaPullEngine implements PullEngine {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaPullEngine.class);

    private final KafkaPullEngineConfig config;
    private final String bootstrapServers;

    private KafkaProducer<String, byte[]> producer;
    private String topicName;

    @DataPrepperPluginConstructor
    public KafkaPullEngine(final KafkaPullEngineConfig config) {
        this.config = config;
        this.bootstrapServers = String.join(",", config.getBootstrapServers());
    }

    @Override
    public void initialize(final int partitionCount) {
        this.topicName = resolveTopicName();

        createTopic(topicName, partitionCount);

        final Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");

        this.producer = new KafkaProducer<>(producerProps);
        LOG.info("KafkaPullEngine initialized with topic '{}' and {} partition(s)", topicName, partitionCount);
    }

    @Override
    public void write(final int partition, final String key, final byte[] document) {
        final ProducerRecord<String, byte[]> record = new ProducerRecord<>(topicName, partition, key, document);
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                LOG.error("Failed to send record with key '{}' to partition {}", key, partition, exception);
            }
        });
    }

    @Override
    public void flush() {
        if (producer != null) {
            producer.flush();
        }
    }

    @Override
    public void shutdown() {
        if (producer != null) {
            producer.close();
        }
    }

    private String resolveTopicName() {
        if (config.getTopic() != null && config.getTopic().getName() != null) {
            return config.getTopic().getName();
        }
        return null;
    }

    void setTopicName(final String topicName) {
        this.topicName = topicName;
    }

    private void createTopic(final String topicName, final int partitionCount) {
        final Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        try (final AdminClient adminClient = AdminClient.create(adminProps)) {
            final NewTopic newTopic = new NewTopic(topicName, partitionCount, (short) 1);
            adminClient.createTopics(Collections.singleton(newTopic)).all().get();
            LOG.info("Created Kafka topic '{}' with {} partition(s)", topicName, partitionCount);
        } catch (final ExecutionException e) {
            if (e.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException) {
                LOG.info("Kafka topic '{}' already exists", topicName);
            } else {
                throw new RuntimeException("Failed to create Kafka topic: " + topicName, e);
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while creating Kafka topic: " + topicName, e);
        }
    }
}
