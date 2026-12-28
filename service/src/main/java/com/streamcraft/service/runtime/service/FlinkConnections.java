package com.streamcraft.service.runtime.service;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.flink.client.FlinkConnection;
import com.streamcraft.service.flink.config.FlinkClientConfiguration;
import com.streamcraft.service.flink.config.FlinkGatewayProperties;
import com.streamcraft.service.runtime.model.FlinkAuthType;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.service.FlinkAuthentication.Credentials;
import com.streamcraft.shared.flink.FlinkTls;
import java.net.URI;
import java.util.Map;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

@Component
public class FlinkConnections {
    private final FlinkCredentialStore store;
    private final UiMessageService messages;
    private final RestTemplate defaultClient;
    private final RestTemplateBuilder builder;
    private final FlinkGatewayProperties properties;
    private final FlinkOAuthTokens tokens;
    private FlinkTls cachedTls;
    private RestTemplate clusterClient;

    public FlinkConnections(FlinkCredentialStore store, UiMessageService messages, RestTemplate flinkRestTemplate,
            RestTemplateBuilder builder, FlinkGatewayProperties properties) {
        this.store = store;
        this.messages = messages;
        this.defaultClient = flinkRestTemplate;
        this.builder = builder;
        this.properties = properties;
        this.tokens = new FlinkOAuthTokens(messages);
    }

    public FlinkConnection resolve(FlinkRuntimeTarget target) {
        FlinkTls tls = store.decryptTls(target);
        Credentials credentials = target.getAuthType() == FlinkAuthType.OAUTH2
                ? new Credentials(Map.of(), store.decryptSecret(target), tls)
                : new Credentials(store.decrypt(target), null, tls);
        return resolve(target, credentials, false);
    }

    FlinkConnection resolve(FlinkRuntimeTarget target, Credentials credentials, boolean testing) {
        FlinkTls tls = credentials.tls();
        RestTemplate cluster = client(tls, testing);
        if (target.getAuthType() != FlinkAuthType.OAUTH2) {
            return new FlinkConnection(tls, cluster, credentials::headers, null);
        }
        String url = target.getJobManagerUrl();
        String endpoint = target.getTokenUrl();
        String id = target.getClientId();
        String scope = target.getOauthScope();
        // A separate issuer must never receive the cluster's client certificate.
        boolean separate = !sameOrigin(URI.create(url), URI.create(endpoint));
        RestTemplate issuer = separate ? defaultClient : cluster;
        FlinkOAuthTokens cache = testing ? new FlinkOAuthTokens(messages) : tokens;
        return new FlinkConnection(tls, cluster, () -> Map.of("Authorization",
                cache.bearer(issuer, url, endpoint, id, credentials.clientSecret(), scope, false)), cache::invalidate);
    }

    private static boolean sameOrigin(URI cluster, URI endpoint) {
        return cluster.getScheme().equalsIgnoreCase(endpoint.getScheme())
                && cluster.getHost().equalsIgnoreCase(endpoint.getHost()) && port(cluster) == port(endpoint);
    }

    private static int port(URI uri) {
        if (uri.getPort() != -1) return uri.getPort();
        return "https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80;
    }

    synchronized void reset() {
        tokens.clear();
        cachedTls = null;
        clusterClient = null;
    }

    private synchronized RestTemplate client(FlinkTls tls, boolean testing) {
        if (!tls.enabled()) return defaultClient;
        if (tls.equals(cachedTls)) return clusterClient;
        try {
            RestTemplate client = FlinkClientConfiguration.createClient(builder, properties, tls.sslContext());
            if (!testing) {
                clusterClient = client;
                cachedTls = tls;
            }
            return client;
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(messages.get("runtimeTarget.error.tlsConfig"));
        }
    }
}
