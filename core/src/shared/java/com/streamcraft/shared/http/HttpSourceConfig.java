package com.streamcraft.shared.http;

import static com.streamcraft.shared.http.HttpRequestConfig.number;
import static com.streamcraft.shared.http.HttpRequestConfig.text;

import com.fasterxml.jackson.databind.JsonNode;
import com.jayway.jsonpath.JsonPath;
import java.io.Serializable;
import java.util.Locale;
import java.util.Set;

public record HttpSourceConfig(
        HttpRequestConfig request,
        String body,
        String resultPath,
        PaginationMode paginationMode,
        String pageParam,
        int startPage,
        String pageSizeParam,
        int pageSize,
        int maxPages,
        String hasMorePath,
        String cursorParam,
        String nextCursorPath,
        String initialCursor,
        int pollIntervalMillis,
        int maxPolls,
        String idField,
        String timestampField) implements Serializable {

    public enum PaginationMode { NONE, PAGE_NUMBER, CURSOR }

    public static HttpSourceConfig parse(JsonNode config) {
        HttpRequestConfig request = HttpRequestConfig.parse(config, "GET", Set.of("GET", "POST"));
        JsonNode body = HttpRequestConfig.json(config, "body");
        if (body != null && request.method().equals("GET")) {
            throw new IllegalArgumentException("HTTP source body requires POST.");
        }
        PaginationMode mode;
        try {
            mode = PaginationMode.valueOf(text(config, "paginationMode", "NONE").toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("HTTP paginationMode must be NONE, PAGE_NUMBER or CURSOR.");
        }
        String pageParam = text(config, "pageParam", "page");
        String sizeParam = text(config, "pageSizeParam", "size");
        if (mode == PaginationMode.PAGE_NUMBER && pageParam.equals(sizeParam)) {
            throw new IllegalArgumentException("HTTP pageParam and pageSizeParam must differ.");
        }
        String hasMorePath = path(config, "hasMorePath", "");
        if (mode == PaginationMode.NONE && !hasMorePath.isEmpty()) {
            throw new IllegalArgumentException("HTTP hasMorePath requires PAGE_NUMBER or CURSOR pagination.");
        }
        return new HttpSourceConfig(request, body == null ? null : body.toString(), path(config, "resultPath", "$"),
                mode, pageParam, number(config, "startPage", 1, 0), sizeParam, number(config, "pageSize", 100, 1),
                number(config, "maxPages", 1000, 1), hasMorePath, text(config, "cursorParam", "cursor"),
                path(config, "nextCursorPath", "$.nextCursor"), text(config, "initialCursor", ""),
                number(config, "pollIntervalMillis", 5000, 1), number(config, "maxPolls", 1, 0),
                text(config, "idField", ""), text(config, "timestampField", ""));
    }

    private static String path(JsonNode config, String key, String fallback) {
        String path = text(config, key, fallback);
        if (path.isEmpty()) {
            return path;
        }
        try {
            if (!path.startsWith("$") || path.endsWith("[")) {
                throw new IllegalArgumentException();
            }
            JsonPath.compile(path);
            return path;
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("HTTP " + key + " must be a valid JSONPath starting with $.");
        }
    }

    @Override
    public String toString() {
        return "HttpSourceConfig[paginationMode=" + paginationMode + "]";
    }
}
