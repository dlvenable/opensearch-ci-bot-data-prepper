/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.sink.opensearch.pull_ingestion;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class IndexRouterTest {

    @Mock
    private IndexShardProvider indexShardProvider;

    private IndexRouter indexRouter;

    @BeforeEach
    void setUp() {
        indexRouter = new IndexRouter(indexShardProvider);
    }

    @Test
    void initialize_fetches_shard_count_from_provider() throws IOException {
        when(indexShardProvider.getNumberOfShards("my-index")).thenReturn(5);

        indexRouter.initialize("my-index");

        verify(indexShardProvider).getNumberOfShards("my-index");
        assertThat(indexRouter.getNumberOfShards(), equalTo(5));
    }

    @Test
    void getNumberOfShards_throws_if_not_initialized() {
        assertThrows(IllegalStateException.class, () -> indexRouter.getNumberOfShards());
    }

    @Test
    void getShardForRouting_throws_if_not_initialized() {
        assertThrows(IllegalStateException.class, () -> indexRouter.getShardForRouting("doc1"));
    }

    @Test
    void getShardForRouting_returns_valid_partition() throws IOException {
        when(indexShardProvider.getNumberOfShards("my-index")).thenReturn(5);
        indexRouter.initialize("my-index");

        for (final String id : List.of("abc", "xyz", "doc-001", "a-very-long-document-id-12345")) {
            final int shard = indexRouter.getShardForRouting(id);
            assertThat(shard, greaterThanOrEqualTo(0));
            assertThat(shard, lessThan(5));
        }
    }

    @Test
    void getShardForRouting_is_deterministic() throws IOException {
        when(indexShardProvider.getNumberOfShards("my-index")).thenReturn(3);
        indexRouter.initialize("my-index");

        assertThat(indexRouter.getShardForRouting("test-id"),
                equalTo(indexRouter.getShardForRouting("test-id")));
    }

    @ParameterizedTest
    @CsvSource({
            "1, 0",
            "5, 1",
            "12, 1"
    })
    void getShardForRouting_known_values_for_abc123(final int shardCount, final int expectedShard) throws IOException {
        when(indexShardProvider.getNumberOfShards("my-index")).thenReturn(shardCount);
        indexRouter.initialize("my-index");

        assertThat(indexRouter.getShardForRouting("abc123"), equalTo(expectedShard));
    }

    @Test
    void getShardForRouting_calls_provider_each_time() throws IOException {
        when(indexShardProvider.getNumberOfShards("my-index")).thenReturn(5, 10);
        indexRouter.initialize("my-index");

        final int firstResult = indexRouter.getShardForRouting("abc123");
        final int secondResult = indexRouter.getShardForRouting("abc123");

        assertThat(firstResult, equalTo(IndexRouter.calculateShard("abc123", 5)));
        assertThat(secondResult, equalTo(IndexRouter.calculateShard("abc123", 10)));
    }
}
