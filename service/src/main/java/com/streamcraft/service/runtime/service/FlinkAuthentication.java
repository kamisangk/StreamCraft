package com.streamcraft.service.runtime.service;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.runtime.model.FlinkAuthType;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.web.SaveStandaloneRuntimeTargetRequest;
import com.streamcraft.shared.flink.FlinkTls;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

final class FlinkAuthentication {
    private static final int MAX_FILE_BYTES = 1024 * 1024;
    private static final int MAX_BASE64_LENGTH = 4 * ((MAX_FILE_BYTES + 2) / 3);
    private static final Set<String> RESERVED = Set.of("host", "content-length", "transfer-encoding", "connection",
            "upgrade", "expect", "content-type", "content-encoding", "accept-encoding", "te", "trailer",
            "proxy-authorization", "proxy-connection", "keep-alive", "http2-settings");
    private final FlinkCredentialStore store;
    private final UiMessageService messages;

    public FlinkAuthentication(FlinkCredentialStore store, UiMessageService messages) {
        this.store = store;
        this.messages = messages;
    }

    record Credentials(Map<String, String> headers, String clientSecret, FlinkTls tls) {
        @Override
        public String toString() {
            return "Credentials[redacted]";
        }
    }

    Credentials prepare(FlinkRuntimeTarget target, FlinkRuntimeTarget previous, SaveStandaloneRuntimeTargetRequest request) {
        boolean sameUrl = previous != null && target.getJobManagerUrl().equals(previous.getJobManagerUrl());
        FlinkTls tls = prepareTls(target, previous, request, sameUrl);
        if (request.authType() != FlinkAuthType.OAUTH2) {
            return new Credentials(prepareHeaders(target, previous, request), null, tls);
        }
        String tokenUrl = Objects.toString(request.tokenUrl(), "").strip();
        String clientId = Objects.toString(request.clientId(), "").strip();
        String scope = Objects.toString(request.scope(), "").strip();
        if (tokenUrl.length() > 1024 || !FlinkOAuthTokens.validEndpoint(tokenUrl)
                || !FlinkOAuthTokens.validEndpoint(target.getJobManagerUrl())) throw invalid("oauthUrl");
        if (clientId.isEmpty() || clientId.length() > 255 || clientId.chars().anyMatch(Character::isISOControl)
                || scope.length() > 1024 || scope.chars().anyMatch(Character::isISOControl)) throw invalid("oauthClient");
        String secret = request.clientSecret();
        if (empty(secret)) {
            if (!sameUrl || previous.getAuthType() != FlinkAuthType.OAUTH2 || !tokenUrl.equals(previous.getTokenUrl())
                    || !clientId.equals(previous.getClientId()) || !scope.equals(previous.getOauthScope())) {
                throw invalid("missingCredentials");
            }
            secret = store.decryptSecret(previous);
        }
        if (secret.isBlank() || secret.length() > 4096) throw invalid("oauthClient");
        target.setAuthentication(FlinkAuthType.OAUTH2, null, null, null);
        target.setOAuth(tokenUrl, clientId, scope);
        return new Credentials(Map.of(), secret, tls);
    }

    private FlinkTls prepareTls(FlinkRuntimeTarget target, FlinkRuntimeTarget previous,
            SaveStandaloneRuntimeTargetRequest request, boolean sameUrl) {
        boolean customCa = request.customCa() != null ? request.customCa() : previous != null && previous.isCustomCa();
        boolean mtls = request.mtls() != null ? request.mtls() : previous != null && previous.isMtls();
        if (!customCa && !mtls) return FlinkTls.none();
        if (!target.getJobManagerUrl().startsWith("https://")) throw invalid("tlsConfig");
        boolean reuseCa = customCa && empty(request.trustStore());
        boolean reuseKey = mtls && empty(request.keyStore());
        if (reuseCa && (!sameUrl || !previous.isCustomCa()) || reuseKey && (!sameUrl || !previous.isMtls())) {
            throw invalid("missingCredentials");
        }
        FlinkTls old = reuseCa || reuseKey ? store.decryptTls(previous) : FlinkTls.none();
        target.setTls(customCa, mtls, null);
        return new FlinkTls(
                customCa ? file(reuseCa ? old.trustStore() : request.trustStore()) : null,
                customCa ? password(request.trustStorePassword(), reuseCa ? old.trustStorePassword() : null) : null,
                mtls ? file(reuseKey ? old.keyStore() : request.keyStore()) : null,
                mtls ? password(request.keyStorePassword(), reuseKey ? old.keyStorePassword() : null) : null);
    }

    private String file(String encoded) {
        if (empty(encoded) || encoded.length() > MAX_BASE64_LENGTH) throw invalid("tlsConfig");
        try {
            int length = Base64.getDecoder().decode(encoded).length;
            if (length > 0 && length <= MAX_FILE_BYTES) return encoded;
        } catch (IllegalArgumentException ignored) {
            // Return the same localized error for malformed and oversized files.
        }
        throw invalid("tlsConfig");
    }

    private String password(String value, String fallback) {
        if (empty(value)) return fallback;
        if (value.length() > 4096) throw invalid("tlsConfig");
        return value;
    }

    private static boolean empty(String value) {
        return value == null || value.isEmpty();
    }

    private Map<String, String> prepareHeaders(FlinkRuntimeTarget target, FlinkRuntimeTarget previous,
            SaveStandaloneRuntimeTargetRequest request) {
        FlinkAuthType type = request.authType();
        if (type == null && previous != null && previous.getAuthType() != FlinkAuthType.NONE) {
            throw invalid("missingCredentials");
        }
        if (type == null || type == FlinkAuthType.NONE) return Map.of();
        boolean reuse = previous != null && type == previous.getAuthType()
                && target.getJobManagerUrl().equals(previous.getJobManagerUrl());
        String username = null;
        String names = null;
        Map<String, String> headers = new LinkedHashMap<>();
        switch (type) {
            case BASIC -> {
                username = request.username();
                if (username == null || username.isBlank() || username.length() > 255 || username.contains(":")
                        || username.chars().anyMatch(Character::isISOControl)) throw invalid("username");
                username = username.trim();
                String password = request.password();
                if (password == null || password.isEmpty()) {
                    headers.put("Authorization", authorization(previous, reuse && username.equals(previous.getAuthUsername())));
                } else {
                    byte[] bytes = (username + ":" + password).getBytes(StandardCharsets.UTF_8);
                    headers.put("Authorization", "Basic " + Base64.getEncoder().encodeToString(bytes));
                }
            }
            case BEARER -> {
                String token = request.token();
                if (token == null || token.isEmpty()) {
                    headers.put("Authorization", authorization(previous, reuse));
                } else {
                    if (!token.matches("[!-~]+")) throw invalid("token");
                    headers.put("Authorization", "Bearer " + token);
                }
            }
            case API_KEY, CUSTOM_HEADERS -> {
                if (request.headers() == null || request.headers().isEmpty() || request.headers().size() > 16
                        || type == FlinkAuthType.API_KEY && request.headers().size() != 1) throw invalid("headers");
                Set<String> seen = new HashSet<>();
                Map<String, String> savedHeaders = null;
                for (var header : request.headers()) {
                    String name = header == null ? null : header.name();
                    if (name == null || !name.matches("[!#$%&'*+.^_`|~A-Za-z0-9-]{1,127}")
                            || RESERVED.contains(name.toLowerCase(Locale.ROOT)) || !seen.add(name.toLowerCase(Locale.ROOT))) {
                        throw invalid("headers");
                    }
                    String value = header.value();
                    if (value == null || value.isEmpty()) {
                        if (!reuse) throw invalid("missingCredentials");
                        if (savedHeaders == null) savedHeaders = store.decrypt(previous);
                        value = savedHeaders.get(name);
                        if (value == null) throw invalid("missingCredentials");
                    }
                    if (value.isBlank() || !value.matches("[ -~]+")) throw invalid("headers");
                    headers.put(name, value.trim());
                }
                names = String.join(",", headers.keySet());
            }
        }
        if (FlinkCredentialStore.encode(headers).length() > 16384) throw invalid("tooLarge");
        target.setAuthentication(type, username, names, null);
        return headers;
    }

    private String authorization(FlinkRuntimeTarget previous, boolean reuse) {
        String value = reuse ? store.decrypt(previous).get("Authorization") : null;
        if (value == null) throw invalid("missingCredentials");
        return value;
    }

    private IllegalArgumentException invalid(String error) {
        return new IllegalArgumentException(messages.get("runtimeTarget.error." + error));
    }
}
