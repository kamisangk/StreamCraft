package com.streamcraft.service.ai.web;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;

// Only creates carry a compiler-built skeleton. Edits retain just the reviewed operation.
record Draft(String conversationId, Long pipelineId, Long baseRevision, long clientRevision, long draftRevision,
             JsonNode definition, String nodeId, String beforeExpression, String expression) implements Serializable {}
