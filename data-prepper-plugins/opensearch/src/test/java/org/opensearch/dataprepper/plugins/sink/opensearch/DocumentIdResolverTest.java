/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.sink.opensearch;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.expression.ExpressionEvaluator;
import org.opensearch.dataprepper.model.event.Event;

import java.util.Optional;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DocumentIdResolverTest {

    @Mock
    private ExpressionEvaluator expressionEvaluator;

    @Mock
    private Event event;

    @Test
    void resolve_uses_document_id_field_when_present() {
        final DocumentIdResolver resolver = new DocumentIdResolver("my_id_field", null, expressionEvaluator);

        when(event.get("my_id_field", String.class)).thenReturn("field-value-123");

        assertThat(resolver.resolve(event), equalTo(Optional.of("field-value-123")));
    }

    @Test
    void resolve_uses_document_id_expression_when_field_is_null() {
        final DocumentIdResolver resolver = new DocumentIdResolver(null, "${/doc_id}", expressionEvaluator);

        when(event.formatString("${/doc_id}", expressionEvaluator)).thenReturn("expr-value-456");

        assertThat(resolver.resolve(event), equalTo(Optional.of("expr-value-456")));
    }

    @Test
    void resolve_prefers_field_over_expression() {
        final DocumentIdResolver resolver = new DocumentIdResolver("my_field", "${/doc_id}", expressionEvaluator);

        when(event.get("my_field", String.class)).thenReturn("from-field");

        assertThat(resolver.resolve(event), equalTo(Optional.of("from-field")));
    }

    @Test
    void resolve_returns_empty_when_both_null() {
        final DocumentIdResolver resolver = new DocumentIdResolver(null, null, expressionEvaluator);

        assertThat(resolver.resolve(event), equalTo(Optional.empty()));
    }

    @Test
    void resolve_returns_empty_when_field_returns_null() {
        final DocumentIdResolver resolver = new DocumentIdResolver("missing_field", null, expressionEvaluator);

        when(event.get("missing_field", String.class)).thenReturn(null);

        assertThat(resolver.resolve(event), equalTo(Optional.empty()));
    }
}
