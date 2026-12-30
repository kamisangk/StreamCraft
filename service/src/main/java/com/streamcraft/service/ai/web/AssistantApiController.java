package com.streamcraft.service.ai.web;

import com.streamcraft.service.ai.model.ModelGateway;
import com.streamcraft.service.ai.service.AssistantAccess;
import com.streamcraft.service.ai.service.StatusEvidence;
import com.streamcraft.service.ai.service.StatusEvidenceService;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;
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
@RequestMapping("/api/ai")
public class AssistantApiController {

    private final AssistantAccess access;
    private final AssistantSessions sessions;
    private final StatusEvidenceService evidence;
    private final ModelGateway model;

    public AssistantApiController(AssistantAccess access, AssistantSessions sessions,
                                  StatusEvidenceService evidence, ModelGateway model) {
        this.access = access;
        this.sessions = sessions;
        this.evidence = evidence;
        this.model = model;
    }

    @GetMapping("/health")
    public ResponseEntity<?> health(Authentication user) {
        return access.allowed(user) ? ResponseEntity.ok(Map.of("modelStatus", model.health())) : error(403, "FORBIDDEN");
    }

    @GetMapping("/sessions/{id}")
    public ResponseEntity<?> session(Authentication user, @PathVariable String id) {
        if (!access.allowed(user)) {
            return error(403, "FORBIDDEN");
        }
        var reference = sessions.find(user.getName(), id, Instant.now());
        return reference == null ? error(404, "SESSION_NOT_FOUND") : ResponseEntity.ok(reference);
    }

    @PostMapping(value = "/status-queries", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> status(Authentication user, HttpServletRequest request, Locale locale) {
        if (!access.allowed(user)) {
            return error(403, "FORBIDDEN");
        }
        StatusQuery query = StatusQuery.read(request);
        if (query == null) {
            return error(400, "INVALID_QUERY");
        }
        StatusQuery.Intent intent = query.intent();
        if (intent == StatusQuery.Intent.UNSUPPORTED) {
            return error(400, "UNSUPPORTED_QUERY");
        }
        String id = query.conversationId();
        Long pipelineId = query.pipelineId();
        if (id != null) {
            var reference = sessions.find(user.getName(), id, Instant.now());
            if (reference == null) {
                return error(404, "SESSION_NOT_FOUND");
            }
            if (query.pipelineName() != null || (pipelineId != null && !pipelineId.equals(reference.pipelineId()))) {
                return error(409, "SCOPE_MISMATCH");
            }
            pipelineId = reference.pipelineId();
        }
        if (intent == StatusQuery.Intent.METRICS && pipelineId == null && query.pipelineName() == null) {
            return error(400, "PIPELINE_REQUIRED");
        }
        StatusEvidence observation = evidence.query(pipelineId, query.pipelineName());
        if ("NEEDS_INPUT".equals(observation.coverage())) {
            id = null;
        } else if (id == null) {
            id = sessions.open(user.getName(), observation.pipelineId(), Instant.now());
        }
        ModelGateway.Result result = explain(intent, observation, locale);
        return ResponseEntity.ok(new Answer(id, observation.pipelineId(), observation, result.code(), result.explanation()));
    }

    private ModelGateway.Result explain(StatusQuery.Intent intent, StatusEvidence observation, Locale locale) {
        if (intent != StatusQuery.Intent.STATUS || observation.pipelineId() == null
                || !"FLINK".equals(observation.source()) || "UNKNOWN".equals(observation.rawState())) {
            return new ModelGateway.Result("NOT_REQUESTED", null);
        }
        int available = (int) observation.metrics().values().stream().filter(StatusEvidence.Metric::available).count();
        var facts = new ModelGateway.Facts(observation.rawState(), available, observation.metrics().size());
        try {
            return model.explain(facts, locale);
        } catch (RuntimeException unavailable) {
            return new ModelGateway.Result("UNAVAILABLE", null);
        }
    }

    @ExceptionHandler(RuntimeException.class)
    ResponseEntity<?> unavailable() {
        return error(503, "UNAVAILABLE");
    }

    private ResponseEntity<?> error(int status, String code) {
        return ResponseEntity.status(status).body(Map.of("code", code));
    }

    record Answer(String conversationId, Long pipelineId, StatusEvidence evidence, String modelStatus, String explanation) {}
}
