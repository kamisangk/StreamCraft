package com.streamcraft.shared.flink;

import java.net.URI;
import java.util.Locale;

/** The base URL is shared by the service REST calls and the Flink submission client. */
public final class FlinkEndpoint {
    private FlinkEndpoint() {
    }

    public static URI parse(String raw) {
        if (raw == null || raw.isBlank()) throw invalid();
        URI uri;
        try {
            uri = URI.create(raw.trim());
        } catch (IllegalArgumentException e) {
            throw invalid();
        }
        boolean https = "https".equalsIgnoreCase(uri.getScheme());
        if ((!https && !"http".equalsIgnoreCase(uri.getScheme())) || uri.getHost() == null
                || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null
                || uri.getPort() == 0 || uri.getPort() > 65535 || uri.getRawAuthority().endsWith(":")) {
            throw invalid();
        }
        String path = uri.getRawPath();
        if (!path.matches("[a-zA-Z0-9/_.~-]*") || !path.equals(uri.normalize().getRawPath())
                || path.contains("//") || path.startsWith("/../") || path.equals("/..")) {
            throw invalid();
        }
        if (path.endsWith("/")) path = path.substring(0, path.length() - 1);
        String port = uri.getPort() == -1 || uri.getPort() == (https ? 443 : 80) ? "" : ":" + uri.getPort();
        return URI.create((https ? "https://" : "http://") + uri.getHost().toLowerCase(Locale.ROOT) + port + path);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Expected an HTTP(S) JobManager URL with an optional proxy path.");
    }
}
