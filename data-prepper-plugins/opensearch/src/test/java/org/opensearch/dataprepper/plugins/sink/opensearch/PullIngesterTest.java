/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.sink.opensearch;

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
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;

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
        when(indexConfiguration.getDocumentId()).thenReturn("${/doc_id}");
        when(indexConfiguration.getVersionExpression()).thenReturn("${/version}");
        lenient().when(indexConfiguration.getDocumentIdField()).thenReturn(null);
        lenient().when(indexConfiguration.getDocumentRootKey()).thenReturn(null);
        lenient().when(indexConfiguration.getIndexAlias()).thenReturn("test-index");

        lenient().when(sinkContext.getTagsTargetKey()).thenReturn(null);
        lenient().when(sinkContext.getIncludeKeys()).thenReturn(null);
        lenient().when(sinkContext.getExcludeKeys()).thenReturn(null);

        pullIngester = new PullIngester(pullEngine, openSearchSinkConfig, expressionEvaluator,
                sinkContext, eventActionResolver);
    }

    @Test
    void initialize_calls_pull_engine_with_single_partition() throws IOException {
        pullIngester.initialize();
        verify(pullEngine).initialize(1);
    }

    @Test
    void output_writes_event_to_pull_engine() throws Exception {
        final Event event = createEvent(Map.of("doc_id", "abc123", "version", "1000", "field", "value"));

        when(event.formatString("${/doc_id}", expressionEvaluator)).thenReturn("abc123");
        when(event.formatString("${/version}", expressionEvaluator)).thenReturn("1000");
        when(eventActionResolver.resolveAction(event, "test-index")).thenReturn("index");

        pullIngester.output(List.of(new Record<>(event)));

        final ArgumentCaptor<byte[]> documentCaptor = ArgumentCaptor.forClass(byte[].class);
        verify(pullEngine).write(eq(0), eq("abc123"), documentCaptor.capture());
        verify(pullEngine).flush();
        verify(event.getEventHandle()).release(true);

        final Map<String, Object> envelope = OBJECT_MAPPER.readValue(documentCaptor.getValue(), Map.class);
        assertThat(envelope.get("_id"), equalTo("abc123"));
        assertThat(envelope.get("_version"), equalTo("1000"));
        assertThat(envelope.get("_op_type"), equalTo("index"));
        assertThat(envelope.get("_source"), notNullValue());
    }

    @Test
    void output_releases_event_handle_false_on_failure() {
        final Event event = createEvent(Map.of("field", "value"));

        when(event.formatString("${/doc_id}", expressionEvaluator)).thenThrow(new RuntimeException("missing field"));

        pullIngester.output(List.of(new Record<>(event)));

        verify(pullEngine, never()).write(anyInt(), anyString(), any(byte[].class));
        verify(pullEngine).flush();
        verify(event.getEventHandle()).release(false);
    }

    @Test
    void shutdown_delegates_to_pull_engine() {
        pullIngester.shutdown();
        verify(pullEngine).shutdown();
    }

    @Test
    void buildEnvelope_creates_correct_json() throws IOException {
        final byte[] result = pullIngester.buildEnvelope("id1", 12345L, "{\"key\":\"val\"}", "create");

        final Map<String, Object> envelope = OBJECT_MAPPER.readValue(result, Map.class);
        assertThat(envelope.get("_id"), equalTo("id1"));
        assertThat(envelope.get("_version"), equalTo("12345"));
        assertThat(envelope.get("_op_type"), equalTo("create"));

        @SuppressWarnings("unchecked")
        final Map<String, Object> source = (Map<String, Object>) envelope.get("_source");
        assertThat(source.get("key"), equalTo("val"));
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
