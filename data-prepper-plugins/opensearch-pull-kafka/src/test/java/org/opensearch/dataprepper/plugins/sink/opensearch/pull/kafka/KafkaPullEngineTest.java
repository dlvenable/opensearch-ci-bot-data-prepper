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
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class KafkaPullEngineTest {

    @Mock
    private KafkaPullEngineConfig config;

    @Mock
    private KafkaPullEngineConfig.TopicConfig topicConfig;

    @BeforeEach
    void setUp() {
        when(config.getBootstrapServers()).thenReturn(List.of("localhost:9092"));
        lenient().when(config.getTopic()).thenReturn(topicConfig);
        lenient().when(topicConfig.getName()).thenReturn("test-topic");
    }

    @Test
    void write_sends_record_to_correct_partition() throws Exception {
        final KafkaPullEngine engine = new KafkaPullEngine(config);

        try (final MockedStatic<AdminClient> adminClientStatic = mockAdminClient();
             final MockedConstruction<KafkaProducer> producerConstruction = mockConstruction(KafkaProducer.class)) {

            engine.initialize(1);

            final KafkaProducer<String, byte[]> mockProducer = producerConstruction.constructed().get(0);
            final byte[] document = "{\"_id\":\"abc\"}".getBytes(StandardCharsets.UTF_8);

            engine.write(0, "abc", document);

            @SuppressWarnings("unchecked")
            final ArgumentCaptor<ProducerRecord<String, byte[]>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
            verify(mockProducer).send(captor.capture(), any());

            final ProducerRecord<String, byte[]> record = captor.getValue();
            assertThat(record.topic(), equalTo("test-topic"));
            assertThat(record.partition(), equalTo(0));
            assertThat(record.key(), equalTo("abc"));
            assertThat(record.value(), equalTo(document));
        }
    }

    @Test
    void flush_delegates_to_producer() throws Exception {
        final KafkaPullEngine engine = new KafkaPullEngine(config);

        try (final MockedStatic<AdminClient> adminClientStatic = mockAdminClient();
             final MockedConstruction<KafkaProducer> producerConstruction = mockConstruction(KafkaProducer.class)) {

            engine.initialize(1);

            final KafkaProducer<String, byte[]> mockProducer = producerConstruction.constructed().get(0);
            engine.flush();

            verify(mockProducer).flush();
        }
    }

    @Test
    void shutdown_closes_producer() throws Exception {
        final KafkaPullEngine engine = new KafkaPullEngine(config);

        try (final MockedStatic<AdminClient> adminClientStatic = mockAdminClient();
             final MockedConstruction<KafkaProducer> producerConstruction = mockConstruction(KafkaProducer.class)) {

            engine.initialize(1);

            final KafkaProducer<String, byte[]> mockProducer = producerConstruction.constructed().get(0);
            engine.shutdown();

            verify(mockProducer).close();
        }
    }

    @SuppressWarnings("unchecked")
    private MockedStatic<AdminClient> mockAdminClient() throws Exception {
        final AdminClient mockAdmin = mock(AdminClient.class);
        final CreateTopicsResult createTopicsResult = mock(CreateTopicsResult.class);
        final KafkaFuture<Void> future = mock(KafkaFuture.class);

        when(createTopicsResult.all()).thenReturn(future);
        when(future.get()).thenReturn(null);
        when(mockAdmin.createTopics(any())).thenReturn(createTopicsResult);

        final MockedStatic<AdminClient> adminStatic = mockStatic(AdminClient.class);
        adminStatic.when(() -> AdminClient.create(any(java.util.Properties.class))).thenReturn(mockAdmin);
        return adminStatic;
    }
}
