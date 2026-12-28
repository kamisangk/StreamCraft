package com.streamcraft.service.runtime.service;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.config.UiMessageService;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Pattern;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestTemplate;

public final class FlinkOAuthTokens {
    private static final int MAX_RESPONSE_BYTES = 65536;
    private static final Pattern BEARER = Pattern.compile("[a-zA-Z0-9._~+/-]+=*");
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY, DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private final UiMessageService messages;
    private final Clock clock;
    private Entry current;

    private record Key(String cluster, String endpoint, String credentialsHash, String scope) {}
    private record Token(String authorization, Instant refreshAt) {}
    private record Entry(RestTemplate rest, Key key, CompletableFuture<Token> result) {}

    public FlinkOAuthTokens(UiMessageService messages) {
        this(messages, Clock.systemUTC());
    }

    FlinkOAuthTokens(UiMessageService messages, Clock clock) {
        this.messages = messages;
        this.clock = clock;
    }

    public static boolean validEndpoint(String url) {
        if (url == null) return false;
        try {
            URI uri = URI.create(url);
            String host = uri.getHost();
            if (host == null || uri.getRawUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null
                    || uri.getPort() == 0 || uri.getPort() > 65535 || uri.getRawAuthority().endsWith(":")) return false;
            return "https".equalsIgnoreCase(uri.getScheme()) || "http".equalsIgnoreCase(uri.getScheme())
                    && ("localhost".equalsIgnoreCase(host) || "127.0.0.1".equals(host) || "[::1]".equals(host));
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    public String bearer(RestTemplate rest, String clusterUrl, String tokenUrl, String clientId, String clientSecret,
            String scope, boolean forceRefresh) {
        if (!validEndpoint(tokenUrl) || clientId == null || clientId.isBlank() || clientSecret == null
                || clientSecret.isEmpty()) throw failure();
        String id = URLEncoder.encode(clientId, StandardCharsets.UTF_8);
        String secret = URLEncoder.encode(clientSecret, StandardCharsets.UTF_8);
        String requestedScope = scope == null || scope.isBlank() ? "" : scope;
        var key = new Key(clusterUrl, tokenUrl, fingerprint(id + ":" + secret), requestedScope);

        // The runtime has a single target. Share its in-flight exchange without holding the lock during I/O.
        CompletableFuture<Token> pending;
        boolean fetch;
        synchronized (this) {
            fetch = current == null || current.rest() != rest || !key.equals(current.key())
                    || needsRefresh(current.result().getNow(null), forceRefresh);
            if (fetch) current = new Entry(rest, key, new CompletableFuture<>());
            pending = current.result();
        }
        if (fetch) {
            try {
                pending.complete(request(rest, key, id, secret));
            } catch (RuntimeException ex) {
                synchronized (this) {
                    if (current != null && current.result() == pending) current = null;
                }
                // Never retain an upstream exception that might include credentials or the response body.
                pending.complete(null);
            }
        }
        Token token = pending.join();
        if (token == null) throw failure();
        return token.authorization();
    }

    private boolean needsRefresh(Token token, boolean forceRefresh) {
        return token != null && (forceRefresh || !clock.instant().isBefore(token.refreshAt()));
    }

    public synchronized void invalidate(String authorization) {
        Token token = current == null ? null : current.result().getNow(null);
        if (token != null && token.authorization().equals(authorization)) current = null;
    }

    public synchronized void clear() {
        current = null;
    }

    private Token request(RestTemplate rest, Key key, String id, String secret) {
        String scope = key.scope().isEmpty() ? "" : "&scope=" + URLEncoder.encode(key.scope(), StandardCharsets.UTF_8);
        byte[] body = ("grant_type=client_credentials" + scope).getBytes(StandardCharsets.UTF_8);
        Instant started = clock.instant();
        return rest.execute(URI.create(key.endpoint()), HttpMethod.POST, request -> {
            var headers = request.getHeaders();
            headers.setBasicAuth(id, secret);
            headers.setContentType(MediaType.APPLICATION_FORM_URLENCODED);
            headers.setAccept(List.of(MediaType.APPLICATION_JSON));
            request.getBody().write(body);
        }, response -> {
            if (response.getStatusCode().value() != 200) throw failure();
            byte[] bytes = response.getBody().readNBytes(MAX_RESPONSE_BYTES + 1);
            if (bytes.length > MAX_RESPONSE_BYTES) throw failure();
            return parse(bytes, started);
        });
    }

    private Token parse(byte[] bytes, Instant started) throws IOException {
        JsonNode json = JSON.readTree(bytes);
        String token = json.path("access_token").textValue();
        if (json.has("error") || token == null || token.length() > 16384 - "Authorization:Bearer ".length()
                || !BEARER.matcher(token).matches()
                || json.has("token_type") && !"Bearer".equalsIgnoreCase(json.get("token_type").textValue())) throw failure();
        Instant refreshAt = started;
        if (json.has("expires_in")) {
            String seconds = json.get("expires_in").asText();
            if (!seconds.matches("[0-9]{1,18}")) throw failure();
            long lifetime = Long.parseLong(seconds);
            if (lifetime == 0) throw failure();
            long marginMillis = lifetime >= 300 ? 30000 : lifetime * 100;
            refreshAt = started.plusSeconds(lifetime).minusMillis(marginMillis);
        }
        return new Token("Bearer " + token, refreshAt);
    }

    private String fingerprint(String credentials) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(credentials.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException ex) {
            throw failure();
        }
    }

    private IllegalArgumentException failure() {
        return new IllegalArgumentException(messages.get("runtimeTarget.error.oauthToken"));
    }
}
