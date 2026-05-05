/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.sink.opensearch.pull_ingestion;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.expression.ExpressionEvaluator;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventHandle;
import org.opensearch.dataprepper.model.event.JacksonEvent;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.sink.SinkContext;
import org.opensearch.dataprepper.plugins.sink.opensearch.DocumentIdResolver;
import org.opensearch.dataprepper.plugins.sink.opensearch.EventActionResolver;
import org.opensearch.dataprepper.plugins.sink.opensearch.OpenSearchSinkConfiguration;
import org.opensearch.dataprepper.plugins.sink.opensearch.PullEngine;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PullIngesterTest {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Mock
    private PullEngine pullEngine;

    @Mock
    private IndexRouter indexRouter;

    @Mock
    private IndexShardProvider indexShardProvider;

    @Mock
    private PullIngestionEnvelopeBuilder envelopeBuilder;

    @Mock
    private DocumentIdResolver documentIdResolver;

    @Mock
    private OpenSearchSinkConfiguration openSearchSinkConfig;

    @Mock
    private ExpressionEvaluator expressionEvaluator;

    @Mock
    private SinkContext sinkContext;

    @Mock
    private EventActionResolver eventActionResolver;

    @Mock
    private IndexConfiguration indexConfiguration;

    private PullIngester pullIngester;

    @BeforeEach
    void setUp() {
        when(openSearchSinkConfig.getIndexConfiguration()).thenReturn(indexConfiguration);
        lenient().when(indexConfiguration.getVersionExpression()).thenReturn("${/version}");
        lenient().when(indexConfiguration.getDocumentRootKey()).thenReturn(null);
        lenient().when(indexConfiguration.getIndexAlias()).thenReturn("test-index");
        lenient().when(indexConfiguration.getRoutingField()).thenReturn(null);
        lenient().when(indexConfiguration.getRouting()).thenReturn(null);

        lenient().when(sinkContext.getTagsTargetKey()).thenReturn(null);
        lenient().when(sinkContext.getIncludeKeys()).thenReturn(null);
        lenient().when(sinkContext.getExcludeKeys()).thenReturn(null);

        pullIngester = new PullIngester(pullEngine, indexRouter, indexShardProvider, envelopeBuilder, documentIdResolver,
                openSearchSinkConfig, expressionEvaluator, sinkContext, eventActionResolver);
    }

    @Test
    void initialize_initializes_index_router_and_pull_engine() throws IOException {
        when(indexRouter.getNumberOfShards()).thenReturn(5);
        when(indexShardProvider.getIngestionTopic("test-index")).thenReturn("test-index-ingestion");

        pullIngester.initialize();

        verify(indexRouter).initialize("test-index");
        verify(pullEngine).initialize("test-index-ingestion", 5);
    }

    @Test
    void output_writes_event_to_correct_partition() throws Exception {
        final Event event = createEvent(Map.of("doc_id", "abc123", "version", "1000", "field", "value"));
        final byte[] envelopeBytes = "envelope".getBytes();

        when(documentIdResolver.resolve(event)).thenReturn(Optional.of("abc123"));
        when(event.formatString("${/version}", expressionEvaluator)).thenReturn("1000");
        when(eventActionResolver.resolveAction(event, "test-index")).thenReturn("index");
        when(envelopeBuilder.build(eq("abc123"), eq(1000L), anyString(), eq("index"))).thenReturn(envelopeBytes);
        when(indexRouter.getShardForRouting("abc123")).thenReturn(3);

        pullIngester.output(List.of(new Record<>(event)));

        verify(pullEngine).write(3, "abc123", envelopeBytes);
        verify(pullEngine).flush();
        verify(event.getEventHandle()).release(true);
    }

    @Test
    void output_releases_event_handle_false_on_failure() {
        final Event event = createEvent(Map.of("field", "value"));

        when(documentIdResolver.resolve(event)).thenReturn(Optional.empty());

        pullIngester.output(List.of(new Record<>(event)));

        verify(pullEngine, never()).write(anyInt(), anyString(), any(byte[].class));
        verify(pullEngine).flush();
        verify(event.getEventHandle()).release(false);
    }

    @Test
    void output_uses_routing_field_when_configured() throws Exception {
        when(indexConfiguration.getRoutingField()).thenReturn("tenant_id");

        pullIngester = new PullIngester(pullEngine, indexRouter, indexShardProvider, envelopeBuilder, documentIdResolver,
                openSearchSinkConfig, expressionEvaluator, sinkContext, eventActionResolver);

        final Event event = createEvent(Map.of("doc_id", "abc123", "version", "1", "tenant_id", "tenant-A"));

        when(documentIdResolver.resolve(event)).thenReturn(Optional.of("abc123"));
        when(event.formatString("${/version}", expressionEvaluator)).thenReturn("1");
        when(event.get("tenant_id", String.class)).thenReturn("tenant-A");
        when(eventActionResolver.resolveAction(event, "test-index")).thenReturn("index");
        when(envelopeBuilder.build(eq("abc123"), eq(1L), anyString(), eq("index"))).thenReturn(new byte[0]);
        when(indexRouter.getShardForRouting("tenant-A")).thenReturn(2);

        pullIngester.output(List.of(new Record<>(event)));

        verify(indexRouter).getShardForRouting("tenant-A");
        verify(pullEngine).write(eq(2), eq("abc123"), any(byte[].class));
    }

    @Test
    void shutdown_delegates_to_pull_engine() {
        pullIngester.shutdown();
        verify(pullEngine).shutdown();
    }

    @Test
    void output_with_empty_records_only_flushes() {
        pullIngester.output(Collections.emptyList());

        verify(pullEngine, never()).write(anyInt(), anyString(), any(byte[].class));
        verify(pullEngine).flush();
    }

    private Event createEvent(final Map<String, Object> data) {
        final Event event = mock(Event.class);
        final EventHandle eventHandle = mock(EventHandle.class);
        lenient().when(event.getEventHandle()).thenReturn(eventHandle);
        lenient().when(event.toJsonString()).thenReturn(toJson(data));

        lenient().when(event.jsonBuilder()).thenReturn(JacksonEvent.builder()
                .withEventType("event")
                .withData(data)
                .build()
                .jsonBuilder());

        return event;
    }

    private String toJson(final Map<String, Object> data) {
        try {
            return OBJECT_MAPPER.writeValueAsString(data);
        } catch (final JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }
}
