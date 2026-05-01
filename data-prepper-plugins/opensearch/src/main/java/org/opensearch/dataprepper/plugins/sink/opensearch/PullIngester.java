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
import org.opensearch.dataprepper.expression.ExpressionEvaluator;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.sink.SinkContext;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.DocumentBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

public class PullIngester implements Ingester {
    private static final Logger LOG = LoggerFactory.getLogger(PullIngester.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final int PHASE_1_PARTITION_COUNT = 1;

    private final PullEngine pullEngine;
    private final OpenSearchSinkConfiguration openSearchSinkConfig;
    private final ExpressionEvaluator expressionEvaluator;
    private final SinkContext sinkContext;
    private final EventActionResolver eventActionResolver;

    private final String documentId;
    private final String documentIdField;
    private final String versionExpression;
    private final String documentRootKey;

    public PullIngester(final PullEngine pullEngine,
                        final OpenSearchSinkConfiguration openSearchSinkConfig,
                        final ExpressionEvaluator expressionEvaluator,
                        final SinkContext sinkContext,
                        final EventActionResolver eventActionResolver) {
        this.pullEngine = pullEngine;
        this.openSearchSinkConfig = openSearchSinkConfig;
        this.expressionEvaluator = expressionEvaluator;
        this.sinkContext = sinkContext;
        this.eventActionResolver = eventActionResolver;

        this.documentId = openSearchSinkConfig.getIndexConfiguration().getDocumentId();
        this.documentIdField = openSearchSinkConfig.getIndexConfiguration().getDocumentIdField();
        this.versionExpression = openSearchSinkConfig.getIndexConfiguration().getVersionExpression();
        this.documentRootKey = openSearchSinkConfig.getIndexConfiguration().getDocumentRootKey();
    }

    @Override
    public void initialize() throws IOException {
        pullEngine.initialize(PHASE_1_PARTITION_COUNT);
    }

    @Override
    public void output(final Collection<Record<Event>> records) {
        final String indexName = openSearchSinkConfig.getIndexConfiguration().getIndexAlias();

        for (final Record<Event> record : records) {
            final Event event = record.getData();

            try {
                final String docId = resolveDocumentId(event);
                final long version = resolveVersion(event);
                final String action = eventActionResolver.resolveAction(event, indexName);
                final String source = DocumentBuilder.build(event, documentRootKey,
                        sinkContext.getTagsTargetKey(), sinkContext.getIncludeKeys(), sinkContext.getExcludeKeys());

                final byte[] envelope = buildEnvelope(docId, version, source, action);

                pullEngine.write(0, docId, envelope);
                event.getEventHandle().release(true);
            } catch (final Exception e) {
                LOG.error("Failed to write event to pull engine", e);
                event.getEventHandle().release(false);
            }
        }

        pullEngine.flush();
    }

    @Override
    public void shutdown() {
        pullEngine.shutdown();
    }

    byte[] buildEnvelope(final String id, final long version, final String source, final String opType) throws JsonProcessingException {
        final Map<String, Object> envelope = new HashMap<>();
        envelope.put("_id", id);
        envelope.put("_version", String.valueOf(version));
        envelope.put("_op_type", opType);

        try {
            envelope.put("_source", OBJECT_MAPPER.readTree(source));
        } catch (final JsonProcessingException e) {
            LOG.error("Failed to parse source document as JSON, writing as raw string", e);
            envelope.put("_source", source);
        }

        return OBJECT_MAPPER.writeValueAsBytes(envelope);
    }

    private String resolveDocumentId(final Event event) {
        if (documentIdField != null) {
            return event.get(documentIdField, String.class);
        }
        if (documentId != null) {
            return event.formatString(documentId, expressionEvaluator);
        }
        throw new IllegalStateException("document_id is required for pull-based ingestion");
    }

    private long resolveVersion(final Event event) {
        if (versionExpression != null) {
            final String evaluated = event.formatString(versionExpression, expressionEvaluator);
            try {
                return Long.parseLong(evaluated);
            } catch (final NumberFormatException e) {
                throw new RuntimeException(String.format(
                        "document_version expression '%s' evaluated to '%s' which is not a valid long",
                        versionExpression, evaluated), e);
            }
        }
        throw new IllegalStateException("document_version is required for pull-based ingestion");
    }
}
