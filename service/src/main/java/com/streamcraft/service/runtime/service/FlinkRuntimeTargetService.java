package com.streamcraft.service.runtime.service;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.runtime.client.RuntimeTargetValidationGateway;
import com.streamcraft.service.runtime.client.StandaloneValidationResponse;
import com.streamcraft.service.runtime.model.FlinkAuthType;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.model.RuntimeTargetStatus;
import com.streamcraft.service.runtime.model.RuntimeTargetType;
import com.streamcraft.service.runtime.persistence.FlinkRuntimeTargetRepository;
import com.streamcraft.service.runtime.web.SaveStandaloneRuntimeTargetRequest;
import com.streamcraft.shared.flink.FlinkEndpoint;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class FlinkRuntimeTargetService {

    public static final long SINGLETON_ID = 1L;

    private final FlinkRuntimeTargetRepository repository;
    private final RuntimeTargetValidationGateway validationGateway;
    private final UiMessageService messages;
    private final FlinkCredentialStore store;
    private final FlinkAuthentication authentication;
    private final FlinkConnections connections;

    @Autowired
    public FlinkRuntimeTargetService(
            FlinkRuntimeTargetRepository repository,
            RuntimeTargetValidationGateway validationGateway,
            UiMessageService messages, FlinkCredentialStore store, FlinkConnections connections) {
        this.connections = connections;
        this.repository = repository;
        this.validationGateway = validationGateway;
        this.messages = messages == null ? UiMessageService.englishFallback() : messages;
        this.store = store == null ? new FlinkCredentialStore("", this.messages) : store;
        this.authentication = new FlinkAuthentication(this.store, this.messages);
    }

    public FlinkRuntimeTargetService(
            FlinkRuntimeTargetRepository repository,
            RuntimeTargetValidationGateway validationGateway) {
        this(repository, validationGateway, UiMessageService.englishFallback(), null, null);
    }

    public Optional<FlinkRuntimeTarget> findTarget() {
        return repository.findById(SINGLETON_ID);
    }

    public FlinkRuntimeTarget requireTarget() {
        return findTarget()
                .orElseThrow(() -> new IllegalArgumentException(messages.get("runtimeTarget.error.notConfigured")));
    }

    public synchronized FlinkRuntimeTarget saveStandalone(SaveStandaloneRuntimeTargetRequest request) {
        return validate(request, true);
    }

    public FlinkRuntimeTarget testStandalone(SaveStandaloneRuntimeTargetRequest request) {
        return validate(request, false);
    }

    private FlinkRuntimeTarget validate(SaveStandaloneRuntimeTargetRequest request, boolean save) {
        String url;
        try {
            url = FlinkEndpoint.parse(request.jobManagerUrl()).toString();
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(messages.get("runtimeTarget.error.jobManagerUrl"));
        }
        if (url.length() > 255) throw new IllegalArgumentException(messages.get("runtimeTarget.error.jobManagerUrl"));
        FlinkRuntimeTarget previous = findTarget().orElse(null);
        FlinkRuntimeTarget target = new FlinkRuntimeTarget();
        target.setId(SINGLETON_ID);
        target.setType(RuntimeTargetType.FLINK_STANDALONE);
        target.setJobManagerUrl(url);
        if (previous != null) target.setCreatedAt(previous.getCreatedAt());
        var credentials = authentication.prepare(target, previous, request);
        StandaloneValidationResponse validation = check(target, credentials);
        if (validation == null || !validation.reachable()) {
            throw new IllegalArgumentException(validation == null
                    ? messages.get("runtimeTarget.error.validationNoResponse")
                    : validation.statusMessage());
        }
        applyValidationSnapshot(target, validation, validation.statusMessage());
        if (!save) return target;
        if (unchanged(previous, target, request)) {
            // Preserve the exact encrypted binding. Re-encrypting reused secrets would rotate it.
            target.setConnectionRevision(previous.getConnectionRevision());
            target.setAuthentication(previous.getAuthType(), previous.getAuthUsername(), previous.getHeaderNames(),
                    previous.getEncryptedHeaders());
            target.setTls(previous.isCustomCa(), previous.isMtls(), previous.getEncryptedTls());
            return repository.updateValidation(target) == 1 ? target : requireTarget();
        }
        if (credentials.clientSecret() != null) {
            target.setAuthentication(FlinkAuthType.OAUTH2, null, null, store.encryptSecret(target, credentials.clientSecret()));
        } else if (!credentials.headers().isEmpty()) {
            target.setAuthentication(target.getAuthType(), target.getAuthUsername(), target.getHeaderNames(),
                    store.encrypt(target, credentials.headers()));
        }
        if (credentials.tls().enabled()) {
            target.setTls(target.isCustomCa(), target.isMtls(), store.encryptTls(target, credentials.tls()));
        }
        target.setConnectionRevision(UUID.randomUUID().toString());
        FlinkRuntimeTarget saved = repository.save(target);
        if (connections != null) connections.reset();
        return saved;
    }

    // Authentication preparation has already validated blank-field reuse against this endpoint.
    // An explicitly supplied secret or TLS file always denotes a new connection generation.
    private boolean unchanged(FlinkRuntimeTarget previous, FlinkRuntimeTarget target,
                              SaveStandaloneRuntimeTargetRequest request) {
        return previous != null && previous.getType() == target.getType()
                && target.getJobManagerUrl().equals(previous.getJobManagerUrl())
                && previous.getAuthType() == target.getAuthType()
                && Objects.equals(previous.getAuthUsername(), target.getAuthUsername())
                && Objects.equals(previous.getHeaderNames(), target.getHeaderNames())
                && Objects.equals(previous.getTokenUrl(), target.getTokenUrl())
                && Objects.equals(previous.getClientId(), target.getClientId())
                && Objects.equals(previous.getOauthScope(), target.getOauthScope())
                && previous.isCustomCa() == target.isCustomCa() && previous.isMtls() == target.isMtls()
                && empty(request.password()) && empty(request.token()) && empty(request.clientSecret())
                && empty(request.trustStore()) && empty(request.trustStorePassword())
                && empty(request.keyStore()) && empty(request.keyStorePassword())
                && (request.headers() == null || request.headers().stream().allMatch(h -> h != null && empty(h.value())));
    }

    private static boolean empty(String input) {
        return input == null || input.isEmpty();
    }

    private StandaloneValidationResponse check(FlinkRuntimeTarget target, FlinkAuthentication.Credentials prepared) {
        String url = FlinkEndpoint.parse(target.getJobManagerUrl()).toString();
        if (target.getAuthType() == FlinkAuthType.NONE && !target.isCustomCa() && !target.isMtls()) {
            return validationGateway.validateStandalone(url);
        }
        var connection = prepared == null ? connections.resolve(target) : connections.resolve(target, prepared, true);
        return validationGateway.validateStandalone(url, connection);
    }

    public FlinkRuntimeTarget revalidate() {
        FlinkRuntimeTarget target = findTarget().orElse(null);
        if (target == null) {
            return null;
        }
        FlinkRuntimeTarget snapshot = new FlinkRuntimeTarget();
        snapshot.setId(target.getId());
        snapshot.setType(target.getType());
        snapshot.setJobManagerUrl(target.getJobManagerUrl());
        snapshot.setAuthentication(target.getAuthType(), target.getAuthUsername(), target.getHeaderNames(), target.getEncryptedHeaders());
        snapshot.setOAuth(target.getTokenUrl(), target.getClientId(), target.getOauthScope());
        snapshot.setTls(target.isCustomCa(), target.isMtls(), target.getEncryptedTls());
        snapshot.setConnectionRevision(target.getConnectionRevision());
        StandaloneValidationResponse validation = null;
        String statusMessage;
        try {
            validation = check(snapshot, null);
            statusMessage = validation == null
                    ? messages.get("runtimeTarget.error.validationNoResponse")
                    : validation.statusMessage();
        } catch (RuntimeException ex) {
            statusMessage = messages.get("runtimeTarget.error.validationFailed");
        }
        applyValidationSnapshot(snapshot, validation, statusMessage);
        return repository.updateValidation(snapshot) == 1 ? snapshot : requireTarget();
    }

    private void applyValidationSnapshot(FlinkRuntimeTarget target,
            StandaloneValidationResponse validation, String statusMessage) {
        target.setStatus(validation != null && validation.reachable()
                ? RuntimeTargetStatus.CONNECTED
                : RuntimeTargetStatus.UNREACHABLE);
        target.setStatusMessage(statusMessage);
        target.setFlinkVersion(validation == null ? null : validation.flinkVersion());
        target.setTaskManagerCount(validation == null ? null : validation.taskManagerCount());
        target.setTotalSlots(validation == null ? null : validation.totalSlots());
        target.setAvailableSlots(validation == null ? null : validation.availableSlots());
        target.setLastValidatedAt(Instant.now());
    }
}
