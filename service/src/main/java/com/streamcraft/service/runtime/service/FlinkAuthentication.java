package com.streamcraft.service.runtime.service;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.runtime.model.FlinkAuthType;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.web.SaveStandaloneRuntimeTargetRequest;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

final class FlinkAuthentication {
    private static final Set<String> RESERVED = Set.of("host", "content-length", "transfer-encoding", "connection",
            "upgrade", "expect", "content-type", "content-encoding", "accept-encoding", "te", "trailer",
            "proxy-authorization", "proxy-connection", "keep-alive", "http2-settings");
    private final FlinkCredentialStore store;
    private final UiMessageService messages;

    public FlinkAuthentication(FlinkCredentialStore store, UiMessageService messages) {
        this.store = store;
        this.messages = messages;
    }

    Map<String, String> prepare(FlinkRuntimeTarget target, FlinkRuntimeTarget previous,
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
