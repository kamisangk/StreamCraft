package com.streamcraft.service.ai.settings;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.streamcraft.service.ai.service.AssistantAccess;
import com.streamcraft.service.ai.settings.AiSettingsService.Change;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.Map;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/settings/ai")
public class AiSettingsController {
    private static final JsonMapper JSON = JsonMapper.builder()
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();
    private final AssistantAccess access;
    private final AiSettingsService service;
    private final AiConnectionTester tester;

    public AiSettingsController(AssistantAccess access, AiSettingsService service, AiConnectionTester tester) {
        this.access = access;
        this.service = service;
        this.tester = tester;
    }

    @GetMapping
    public ResponseEntity<?> get(Authentication user) {
        if (!access.administrator(user)) return error(403, "FORBIDDEN");
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(service.current());
    }

    @PutMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> save(Authentication user, HttpServletRequest request) {
        if (!access.administrator(user)) return error(403, "FORBIDDEN");
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(service.save(read(request)));
    }

    @PostMapping(value = "/test", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> test(Authentication user, HttpServletRequest request) {
        if (!access.administrator(user)) return error(403, "FORBIDDEN");
        var change = read(request);
        boolean passed = tester.test(service.candidate(change, true));
        if (!access.administrator(user)) return error(403, "FORBIDDEN");
        if (service.current().revision() != change.revision()) return error(409, "CONFLICT");
        return passed ? ResponseEntity.ok(Map.of("status", "OK")) : error(422, "TEST_FAILED");
    }

    private static Change read(HttpServletRequest request) {
        try {
            byte[] data = request.getInputStream().readNBytes(16385);
            if (request.getQueryString() == null && data.length <= 16384) {
                Change change = JSON.readValue(data, Change.class);
                if (change != null) return change;
            }
        } catch (IOException ignored) {
            // Model credentials or raw parser diagnostics must not reach logs or responses.
        }
        throw new AiSettingsService.Invalid();
    }

    @ExceptionHandler(RuntimeException.class)
    ResponseEntity<?> failure(RuntimeException failure) {
        if (failure instanceof AiSettingsService.Conflict) return error(409, "CONFLICT");
        if (failure instanceof AiSettingsService.Invalid) return error(400, "INVALID_SETTINGS");
        return error(503, "UNAVAILABLE");
    }

    private static ResponseEntity<?> error(int status, String code) {
        return ResponseEntity.status(status).body(Map.of("code", code));
    }
}
