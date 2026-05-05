/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.sink.opensearch.pull_ingestion;

import org.apache.http.HttpEntity;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.client.Response;
import org.opensearch.client.RestClient;
import org.opensearch.client.RestHighLevelClient;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class IndexShardProviderTest {

    private static final String SETTINGS_RESPONSE = "{\n" +
            "  \"my-index\": {\n" +
            "    \"settings\": {\n" +
            "      \"index\": {\n" +
            "        \"ingestion_source\": {\n" +
            "          \"type\": \"kafka\",\n" +
            "          \"param\": {\n" +
            "            \"bootstrap_servers\": \"kafka:9092\",\n" +
            "            \"topic\": \"my-index-ingestion\"\n" +
            "          }\n" +
            "        },\n" +
            "        \"number_of_shards\": \"5\",\n" +
            "        \"number_of_replicas\": \"1\"\n" +
            "      }\n" +
            "    }\n" +
            "  }\n" +
            "}";

    @Mock
    private RestHighLevelClient restHighLevelClient;

    @Mock
    private RestClient restClient;

    @Mock
    private Response response;

    @Mock
    private HttpEntity httpEntity;

    private IndexShardProvider indexShardProvider;

    @BeforeEach
    void setUp() {
        when(restHighLevelClient.getLowLevelClient()).thenReturn(restClient);
        indexShardProvider = new IndexShardProvider(restHighLevelClient);
    }

    @Test
    void getNumberOfShards_fetches_from_cluster() throws IOException {
        mockSettingsResponse(SETTINGS_RESPONSE);

        assertThat(indexShardProvider.getNumberOfShards("my-index"), equalTo(5));
    }

    @Test
    void getIngestionTopic_fetches_from_cluster() throws IOException {
        mockSettingsResponse(SETTINGS_RESPONSE);

        assertThat(indexShardProvider.getIngestionTopic("my-index"), equalTo("my-index-ingestion"));
    }

    @Test
    void getNumberOfShards_caches_result() throws IOException {
        mockSettingsResponse(SETTINGS_RESPONSE);

        indexShardProvider.getNumberOfShards("my-index");
        indexShardProvider.getNumberOfShards("my-index");
        indexShardProvider.getNumberOfShards("my-index");

        verify(restClient, times(1)).performRequest(any());
    }

    @Test
    void getIngestionTopic_uses_same_cache_as_shards() throws IOException {
        mockSettingsResponse(SETTINGS_RESPONSE);

        indexShardProvider.getNumberOfShards("my-index");
        indexShardProvider.getIngestionTopic("my-index");

        verify(restClient, times(1)).performRequest(any());
    }

    @Test
    void invalidate_causes_refetch() throws IOException {
        mockSettingsResponse(SETTINGS_RESPONSE);
        indexShardProvider.getNumberOfShards("my-index");

        indexShardProvider.invalidate("my-index");

        final String updatedResponse = SETTINGS_RESPONSE.replace("\"5\"", "\"10\"");
        mockSettingsResponse(updatedResponse);

        assertThat(indexShardProvider.getNumberOfShards("my-index"), equalTo(10));
        verify(restClient, times(2)).performRequest(any());
    }

    @Test
    void getNumberOfShards_throws_when_settings_missing() throws IOException {
        mockSettingsResponse("{\"my-index\": {\"settings\": {}}}");

        assertThrows(IllegalStateException.class, () -> indexShardProvider.getNumberOfShards("my-index"));
    }

    @Test
    void getIngestionTopic_throws_when_ingestion_source_missing() throws IOException {
        final String noIngestionSource = "{\n" +
                "  \"my-index\": {\n" +
                "    \"settings\": {\n" +
                "      \"index\": {\n" +
                "        \"number_of_shards\": \"5\"\n" +
                "      }\n" +
                "    }\n" +
                "  }\n" +
                "}";
        mockSettingsResponse(noIngestionSource);

        assertThrows(IllegalStateException.class, () -> indexShardProvider.getIngestionTopic("my-index"));
    }

    private void mockSettingsResponse(final String json) throws IOException {
        when(httpEntity.getContent()).thenReturn(new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)));
        when(response.getEntity()).thenReturn(httpEntity);
        when(restClient.performRequest(any())).thenReturn(response);
    }
}
