package com.streamcraft.service.scheduler;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.streamcraft.service.ai.service.AssistantAccess;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/inspections")
public class InspectionApiController {
    private static final JsonMapper JSON = JsonMapper.builder()
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

    private final AssistantAccess access;
    private final InspectionService inspections;
    private final InspectionPreviewSession session;
    private final boolean enabled;

    public InspectionApiController(AssistantAccess access, InspectionService inspections, InspectionPreviewSession session,
                                   @Value("${streamcraft.ai.inspections.enabled:false}") boolean enabled) {
        this.access = access;
        this.inspections = inspections;
        this.session = session;
        this.enabled = enabled;
    }

    record Index(boolean enabled, List<InspectionSchedule> plans) {}
    record Preview(String previewId, InspectionPlan plan, List<Instant> next) {}
    private record Confirmation(String previewId, boolean confirmed) {}
    private record Change(long revision) {}
    private record Manual(long revision, String requestId) {}

    @GetMapping
    public Index list(Authentication user) {
        return new Index(enabled, inspections.list(owner(user, false)));
    }

    @PostMapping(value = "/preview", consumes = MediaType.APPLICATION_JSON_VALUE)
    public Preview preview(Authentication user, HttpServletRequest request) {
        String owner = owner(user, true);
        InspectionPlan plan = read(request, InspectionPlan.class);
        List<Instant> next = inspections.preview(owner, plan);
        return new Preview(session.store(owner, plan, Instant.now()), plan, next);
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public InspectionSchedule create(Authentication user, HttpServletRequest request) {
        String owner = owner(user, true);
        Confirmation body = read(request, Confirmation.class);
        if (!body.confirmed()) throw new IllegalArgumentException();
        String id = id(body.previewId());
        return inspections.create(owner, id, session.reviewed(owner, id, Instant.now()));
    }

    @PostMapping(value = "/{id}/pause", consumes = MediaType.APPLICATION_JSON_VALUE)
    public InspectionSchedule pause(Authentication user, @PathVariable String id, HttpServletRequest request) {
        return inspections.pause(owner(user, true), id(id), revision(read(request, Change.class).revision()));
    }

    @PostMapping(value = "/{id}/resume", consumes = MediaType.APPLICATION_JSON_VALUE)
    public InspectionSchedule resume(Authentication user, @PathVariable String id, HttpServletRequest request) {
        return inspections.resume(owner(user, true), id(id), revision(read(request, Change.class).revision()));
    }

    @PostMapping(value = "/{id}/run", consumes = MediaType.APPLICATION_JSON_VALUE)
    public InspectionRun run(Authentication user, @PathVariable String id, HttpServletRequest request) {
        String owner = owner(user, true);
        Manual body = read(request, Manual.class);
        return inspections.runNow(owner, id(id), revision(body.revision()), id(body.requestId()));
    }

    @GetMapping("/{id}/history")
    public List<InspectionRun> history(Authentication user, @PathVariable String id) {
        return inspections.history(owner(user, false), id(id));
    }

    @GetMapping("/{id}/history/{runId}")
    public InspectionRun detail(Authentication user, @PathVariable String id, @PathVariable String runId) {
        return inspections.detail(owner(user, false), id(id), id(runId));
    }

    private String owner(Authentication user, boolean write) {
        if ((write && !enabled) || !access.allowed(user)) throw new AccessDeniedException("Inspection access denied");
        return user.getName();
    }

    private static String id(String value) {
        if (value == null || !UUID.fromString(value).toString().equals(value)) throw new IllegalArgumentException();
        return value;
    }

    private static long revision(long revision) {
        if (revision < 1) throw new IllegalArgumentException();
        return revision;
    }

    private static <T> T read(HttpServletRequest request, Class<T> type) {
        try {
            byte[] bytes = request.getInputStream().readNBytes(1025);
            if (bytes.length <= 1024 && request.getQueryString() == null) {
                T body = JSON.readValue(bytes, type);
                if (body != null) return body;
            }
        } catch (IOException ignored) {
            // Keep parser diagnostics and request data private.
        }
        throw new IllegalArgumentException();
    }

    @ExceptionHandler(RuntimeException.class)
    ResponseEntity<?> error(RuntimeException failure) {
        if (failure instanceof AccessDeniedException) return error(403, "FORBIDDEN");
        if (failure instanceof NoSuchElementException) return error(404, "NOT_FOUND");
        if (failure instanceof IllegalArgumentException) return error(400, "INVALID_QUERY");
        if (failure instanceof IllegalStateException) return error(409, "CONFLICT");
        return error(503, "UNAVAILABLE");
    }

    private ResponseEntity<?> error(int status, String code) {
        return ResponseEntity.status(status).body(Map.of("code", code, "traceId", UUID.randomUUID().toString()));
    }
}
