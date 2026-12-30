package com.streamcraft.service.ai.web;

import com.fasterxml.jackson.databind.JsonNode;
import com.streamcraft.service.ai.draft.DraftCompiler;
import com.streamcraft.service.ai.service.AssistantAccess;
import com.streamcraft.service.ai.service.DraftPreview;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.service.PipelineDefinitionService;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/ai/drafts")
public class DraftApiController {
    private final boolean enabled;
    private final AssistantAccess access;
    private final AssistantSessions sessions;
    private final PipelineRepository pipelines;
    private final PipelineDefinitionService definitions;
    private final DraftCompiler compiler;
    private final DraftPreview preview;

    public DraftApiController(@Value("${streamcraft.ai.drafts.enabled:false}") boolean enabled,
                              AssistantAccess access, AssistantSessions sessions, PipelineRepository pipelines,
                              PipelineDefinitionService definitions, DraftCompiler compiler, DraftPreview preview) {
        this.enabled = enabled;
        this.access = access;
        this.sessions = sessions;
        this.pipelines = pipelines;
        this.definitions = definitions;
        this.compiler = compiler;
        this.preview = preview;
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> generate(Authentication user, HttpServletRequest request, Locale locale) {
        if (!enabled || !access.allowed(user)) return error(403, "FORBIDDEN");
        DraftQuery query = DraftQuery.read(request, DraftQuery.class);
        if (query == null || !query.valid()) return error(400, "INVALID_QUERY");
        String owner = user.getName();
        String id = query.conversationId();
        long expected = query.draftRevision() == null ? 0 : query.draftRevision();
        if (id != null) {
            var reference = sessions.find(owner, id, Instant.now());
            if (reference == null) return error(404, "DRAFT_NOT_FOUND");
            if (!Objects.equals(reference.pipelineId(), query.pipelineId())) return conflict();
        }
        Draft previous = id == null ? null : sessions.draft(owner, id, Instant.now());
        if (expected != (previous == null ? 0 : previous.draftRevision())
                || !current(query.pipelineId(), query.baseRevision())) return conflict();
        JsonNode base = query.definition();
        if (base == null || base.isNull()) {
            base = query.pipelineId() == null ? null : definitions.getDefinition(query.pipelineId());
        }
        DraftCompiler.Result result;
        try {
            result = compiler.compile(query.instruction(), query.targetNodeId(), base, locale);
        } catch (IllegalArgumentException ambiguous) {
            return error(422, "NEEDS_INPUT");
        }
        if (!access.allowed(user)) return error(403, "FORBIDDEN");
        if (!current(query.pipelineId(), query.baseRevision())) return conflict();
        if (id == null) id = sessions.open(owner, query.pipelineId(), Instant.now());
        Draft draft = new Draft(id, query.pipelineId(), query.baseRevision(), query.clientRevision(), expected + 1,
                base == null ? result.definition() : null, result.nodeId(), result.beforeExpression(), result.expression());
        return sessions.publish(owner, draft, Instant.now()) ? ResponseEntity.ok(draft) : conflict();
    }

    @GetMapping("/{id}")
    public ResponseEntity<?> get(Authentication user, @PathVariable String id) {
        if (!access.allowed(user)) return error(403, "FORBIDDEN");
        Draft draft = sessions.draft(user.getName(), id, Instant.now());
        if (draft == null) return error(404, "DRAFT_NOT_FOUND");
        return current(draft.pipelineId(), draft.baseRevision()) ? ResponseEntity.ok(draft) : conflict();
    }

    @PostMapping(value = "/{id}/preview", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> preview(Authentication user, @PathVariable String id, HttpServletRequest request) {
        if (!enabled || !access.allowed(user)) return error(403, "FORBIDDEN");
        Draft draft = sessions.draft(user.getName(), id, Instant.now());
        if (draft == null) return error(404, "DRAFT_NOT_FOUND");
        var query = DraftQuery.read(request, DraftQuery.Preview.class);
        if (query == null || query.draftRevision() == null || query.clientRevision() == null) {
            return error(400, "INVALID_QUERY");
        }
        if (query.draftRevision() != draft.draftRevision() || query.clientRevision() != draft.clientRevision()
                || !current(draft.pipelineId(), draft.baseRevision())) return conflict();
        var samples = preview.compare(draft.beforeExpression(), draft.expression());
        if (!access.allowed(user)) return error(403, "FORBIDDEN");
        if (!draft.equals(sessions.draft(user.getName(), id, Instant.now()))
                || !current(draft.pipelineId(), draft.baseRevision())) return conflict();
        return ResponseEntity.ok(Map.of("samples", samples));
    }

    private boolean current(Long pipelineId, Long baseRevision) {
        return pipelineId == null ? baseRevision == null
                : baseRevision != null && pipelines.findEditRevision(pipelineId).filter(baseRevision::equals).isPresent();
    }

    @ExceptionHandler(RuntimeException.class)
    ResponseEntity<?> unavailable() {
        return error(503, "UNAVAILABLE");
    }

    private ResponseEntity<?> conflict() {
        return error(409, "CONFLICT");
    }

    private ResponseEntity<?> error(int status, String code) {
        return ResponseEntity.status(status).body(Map.of("code", code));
    }
}
