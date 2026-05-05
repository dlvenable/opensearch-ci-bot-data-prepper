/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.sink.opensearch.pull_ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

class PullIngestionEnvelopeBuilderTest {

    private PullIngestionEnvelopeBuilder envelopeBuilder;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        envelopeBuilder = new PullIngestionEnvelopeBuilder(objectMapper);
    }

    @Test
    void build_creates_correct_envelope() throws IOException {
        final byte[] result = envelopeBuilder.build("id1", 12345L, "{\"key\":\"val\"}", "create");

        @SuppressWarnings("unchecked")
        final Map<String, Object> envelope = objectMapper.readValue(result, Map.class);
        assertThat(envelope.get("_id"), equalTo("id1"));
        assertThat(envelope.get("_version"), equalTo("12345"));
        assertThat(envelope.get("_op_type"), equalTo("create"));

        @SuppressWarnings("unchecked")
        final Map<String, Object> source = (Map<String, Object>) envelope.get("_source");
        assertThat(source.get("key"), equalTo("val"));
    }

    @Test
    void build_handles_non_json_source_as_raw_string() throws IOException {
        final byte[] result = envelopeBuilder.build("id2", 1L, "not-json", "index");

        @SuppressWarnings("unchecked")
        final Map<String, Object> envelope = objectMapper.readValue(result, Map.class);
        assertThat(envelope.get("_source"), equalTo("not-json"));
    }

    @Test
    void build_sets_version_as_string() throws IOException {
        final byte[] result = envelopeBuilder.build("id3", 999L, "{}", "index");

        @SuppressWarnings("unchecked")
        final Map<String, Object> envelope = objectMapper.readValue(result, Map.class);
        assertThat(envelope.get("_version"), equalTo("999"));
    }
}
