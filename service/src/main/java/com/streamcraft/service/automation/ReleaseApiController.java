package com.streamcraft.service.automation;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.streamcraft.service.pipeline.service.PipelineRevisionConflictException;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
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
@RequestMapping("/api")
public class ReleaseApiController {
    private static final Pattern ID = Pattern.compile("[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}");
    private static final JsonMapper JSON = JsonMapper.builder()
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();
    private final ReleaseAccess access;
    private final ReleasePlans plans;
    private final ReleaseSession session;
    private final DeploymentCoordinator deployments;

    public ReleaseApiController(ReleaseAccess access, ReleasePlans plans, ReleaseSession session,
                                DeploymentCoordinator deployments) {
        this.access = access;
        this.plans = plans;
        this.session = session;
        this.deployments = deployments;
    }

    private record Prepare(Long pipelineId, Long baseRevision, Integer parallelism) {}
    private record Confirm(String planRevision, String idempotencyKey) {}
    private record Recheck() {}

    @PostMapping(value = "/deployment-plans", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> prepare(Authentication user, HttpServletRequest request) {
        return prepare(user, request, false);
    }

    @PostMapping(value = "/deployment-plans/rollback", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> rollback(Authentication user, HttpServletRequest request) {
        return prepare(user, request, true);
    }

    private ResponseEntity<?> prepare(Authentication user, HttpServletRequest request, boolean rollback) {
        if (!access.enabled() || !access.interactive(user)) return forbidden();
        var body = read(request, Prepare.class);
        if (body.pipelineId() < 1 || body.baseRevision() < 0 || body.parallelism() < 1 || body.parallelism() > 128) {
            return error(400, "INVALID_QUERY");
        }
        long ticket = session.begin(body.pipelineId());
        var plan = plans.prepare(user.getName(), body.pipelineId(), body.baseRevision(), body.parallelism(), rollback);
        if (!access.interactive(user)) return forbidden();
        session.put(ticket, plan);
        return ResponseEntity.ok(plan.view());
    }

    @PostMapping(value = "/deployment-plans/{id}/confirm", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> confirm(Authentication user, @PathVariable String id, HttpServletRequest request) {
        if (!access.interactive(user)) return forbidden();
        var body = read(request, Confirm.class);
        if (!valid(id) || !valid(body.planRevision()) || !valid(body.idempotencyKey())) return error(400, "INVALID_QUERY");
        var replay = deployments.replay(user.getName(), id, body.planRevision(), body.idempotencyKey());
        if (replay.isPresent()) return ResponseEntity.accepted().body(replay.get());
        if (!access.enabled()) return forbidden();
        var plan = session.get(user.getName(), id);
        if (!body.planRevision().equals(plan.planRevision())) return conflict();
        return ResponseEntity.accepted().body(deployments.confirm(plan, body.idempotencyKey()));
    }

    @GetMapping("/deployments/{id}")
    public ResponseEntity<?> find(Authentication user, @PathVariable String id) {
        if (!access.interactive(user)) return forbidden();
        if (!valid(id)) return error(400, "INVALID_QUERY");
        var result = deployments.find(user.getName(), id);
        return result.isPresent() ? ResponseEntity.ok(result.get()) : error(404, "NOT_FOUND");
    }

    @GetMapping("/deployments")
    public ResponseEntity<?> history(Authentication user, HttpServletRequest request) {
        if (!access.interactive(user)) return forbidden();
        String[] ids = request.getParameterValues("pipelineId");
        if (request.getParameterMap().size() != 1 || ids == null || ids.length != 1 || !ids[0].matches("[1-9][0-9]{0,18}")) {
            return error(400, "INVALID_QUERY");
        }
        try {
            return ResponseEntity.ok(deployments.history(user.getName(), Long.valueOf(ids[0])));
        } catch (NumberFormatException invalid) {
            return error(400, "INVALID_QUERY");
        }
    }

    @PostMapping(value = "/deployments/{id}/recheck", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> recheck(Authentication user, @PathVariable String id, HttpServletRequest request) {
        if (!access.interactive(user)) return forbidden();
        if (!valid(id)) return error(400, "INVALID_QUERY");
        read(request, Recheck.class);
        return ResponseEntity.ok(deployments.recheck(user.getName(), id));
    }

    private static boolean valid(String id) {
        return id != null && ID.matcher(id).matches();
    }

    private static <T> T read(HttpServletRequest request, Class<T> type) {
        try {
            byte[] bytes = request.getInputStream().readNBytes(1025);
            if (bytes.length <= 1024 && request.getQueryString() == null) {
                T query = JSON.readValue(bytes, type);
                if (query != null) return query;
            }
        } catch (IOException ignored) {
            // Avoid returning the parser diagnostic or user input.
        }
        throw new ReleasePlans.Rejected(400, "INVALID_QUERY");
    }

    @ExceptionHandler(ReleasePlans.Rejected.class)
    ResponseEntity<?> rejected(ReleasePlans.Rejected rejection) {
        return error(rejection.status, rejection.code);
    }

    @ExceptionHandler({IllegalArgumentException.class, PipelineRevisionConflictException.class})
    ResponseEntity<?> conflict() {
        return error(409, "CONFLICT");
    }

    @ExceptionHandler(SecurityException.class)
    ResponseEntity<?> forbidden() {
        return error(403, "FORBIDDEN");
    }

    @ExceptionHandler(RuntimeException.class)
    ResponseEntity<?> unavailable() {
        return error(503, "UNAVAILABLE");
    }

    private ResponseEntity<?> error(int status, String code) {
        return ResponseEntity.status(status).body(Map.of("code", code, "traceId", UUID.randomUUID().toString()));
    }
}
