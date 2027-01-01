package com.streamcraft.service.ai.settings;

import com.streamcraft.service.runtime.service.FlinkCredentialStore;
import java.net.URI;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

/** The single Service publishes a new immutable snapshot only after the conditional update commits. */
@Service
public class AiSettingsService {
    private final JdbcTemplate jdbc;
    private final FlinkCredentialStore credentials;
    private volatile AiSettings active;

    public AiSettingsService(JdbcTemplate jdbc, FlinkCredentialStore credentials) {
        this.jdbc = jdbc;
        this.credentials = credentials;
    }

    public AiSettings current() {
        AiSettings result = active;
        return result == null ? load() : result;
    }

    private synchronized AiSettings load() {
        if (active == null) {
            active = jdbc.queryForObject("select * from ai_settings where id = 1", (row, index) -> {
                String url = row.getString("base_url");
                long revision = row.getLong("revision");
                String encrypted = row.getString("encrypted_key");
                String key = "";
                if (encrypted != null) {
                    try {
                        key = credentials.decryptModelKey(url, revision, encrypted);
                    } catch (IllegalArgumentException unreadable) {
                        // Preserve the rest of Service and allow an administrator to replace or remove the key.
                        key = null;
                    }
                }
                return new AiSettings(revision, row.getBoolean("enabled"), row.getBoolean("drafts_enabled"),
                        row.getBoolean("deployments_enabled"), row.getBoolean("inspections_enabled"),
                        row.getBoolean("model_enabled"), url, row.getString("model_name"), key, row.getInt("timeout_ms"));
            });
        }
        return active;
    }

    public record Change(long revision, boolean enabled, boolean draftsEnabled, boolean deploymentsEnabled,
                         boolean inspectionsEnabled, boolean modelEnabled, String baseUrl, String modelName,
                         String apiKey, boolean clearApiKey, int timeoutMs) {
        @Override public String toString() { return "Change[revision=" + revision + "]"; }
    }

    static final class Conflict extends RuntimeException {}
    static final class Invalid extends RuntimeException {}

    AiSettings candidate(Change change, boolean testing) {
        AiSettings previous = current();
        if (change.revision() != previous.revision()) throw new Conflict();
        String url = change.baseUrl().strip();
        String name = change.modelName().strip();
        String key = change.apiKey();
        if (change.timeoutMs() < 100 || change.timeoutMs() > 10000 || url.length() > 1024 || name.length() > 255
                || name.chars().anyMatch(Character::isISOControl) || key.length() > 4096
                || key.chars().anyMatch(c -> c < 33 || c > 126) || (change.clearApiKey() && !key.isEmpty())) {
            throw new Invalid();
        }
        if (!url.isEmpty()) {
            URI endpoint;
            try {
                endpoint = URI.create(url);
            } catch (IllegalArgumentException invalid) {
                throw new Invalid();
            }
            boolean local = "http".equals(endpoint.getScheme()) && "127.0.0.1".equals(endpoint.getHost());
            if (endpoint.getHost() == null || (!local && !"https".equals(endpoint.getScheme()))
                    || endpoint.getRawUserInfo() != null || endpoint.getRawQuery() != null
                    || endpoint.getRawFragment() != null || endpoint.getPort() == 0 || endpoint.getPort() > 65535) {
                throw new Invalid();
            }
        }
        if (!change.clearApiKey() && key.isEmpty() && previous.apiKeyConfigured()) {
            if (previous.apiKey() == null || !url.equals(previous.baseUrl())) throw new Invalid();
            key = previous.apiKey();
        }
        if (!key.isEmpty() && url.isEmpty()) throw new Invalid();
        if ((testing || change.modelEnabled()) && (url.isEmpty() || name.isEmpty() || key.isEmpty())) throw new Invalid();
        return new AiSettings(change.revision() + 1, change.enabled(), change.draftsEnabled(), change.deploymentsEnabled(),
                change.inspectionsEnabled(), change.modelEnabled(), url, name, key, change.timeoutMs());
    }

    synchronized AiSettings save(Change change) {
        AiSettings next = candidate(change, false);
        String cipher = next.apiKeyConfigured()
                ? credentials.encryptModelKey(next.baseUrl(), next.revision(), next.apiKey()) : null;
        int updated = jdbc.update("""
                update ai_settings set revision = ?, enabled = ?, drafts_enabled = ?, deployments_enabled = ?,
                    inspections_enabled = ?, model_enabled = ?, base_url = ?, model_name = ?, encrypted_key = ?, timeout_ms = ?
                where id = 1 and revision = ?
                """, next.revision(), next.enabled(), next.draftsEnabled(), next.deploymentsEnabled(),
                next.inspectionsEnabled(), next.modelEnabled(), next.baseUrl(), next.modelName(), cipher,
                next.timeoutMs(), change.revision());
        if (updated != 1) {
            active = null;
            throw new Conflict();
        }
        active = next;
        return next;
    }
}
