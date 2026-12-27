package com.streamcraft.core.runtime;

import com.streamcraft.shared.influxdb.InfluxDbSourceConfig;
import com.streamcraft.shared.influxdb.InfluxDbSourceConfig.ReadMode;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

final class InfluxDbQueryClient {
    private static final Pattern MEASUREMENT = Pattern.compile("(?i)(\\bfrom\\s+)([A-Za-z_][A-Za-z0-9_.-]*)");
    private final InfluxDbSourceConfig config;
    private final HttpClient client;

    InfluxDbQueryClient(InfluxDbSourceConfig config) {
        this.config = config;
        client = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(config.connectTimeoutMillis())).build();
    }

    String query(InfluxDbSourceSplit split) throws IOException, InterruptedException {
        String url = config.url() + "/query?db=" + encode(config.database()) + "&q=" + encode(sql(split))
                + "&epoch=" + encode(config.epoch());
        if (!config.username().isBlank()) {
            url += "&u=" + encode(config.username());
        }
        if (!config.password().isBlank()) {
            url += "&p=" + encode(config.password());
        }
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(config.queryTimeoutSeconds())).GET().build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) {
            throw new IllegalStateException("InfluxDB Source query failed with status " + response.statusCode()
                    + ": " + response.body());
        }
        return response.body();
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    String sql(InfluxDbSourceSplit split) {
        String base = config.sql();
        if (config.readMode() == ReadMode.FULL) {
            return fullQuery(base, split);
        }
        IncrementalSourceState state = split.state();
        if (state.cursorValue() == null) {
            return base;
        }
        String cursor = cursorLiteral(state.cursorValue());
        if (base.contains("${cursor}")) {
            return base.replace("${cursor}", cursor);
        }
        String predicate = config.cursorField() + " > " + cursor;
        if (!config.idField().isBlank() && state.uniqueIdValue() != null) {
            predicate = "(" + predicate + " or (" + config.cursorField() + " = " + cursor
                    + " and " + config.idField() + " > " + quote(state.uniqueIdValue()) + "))";
        }
        return appendPredicate(base, predicate);
    }

    private String fullQuery(String base, InfluxDbSourceSplit split) {
        if (!split.measurement().isBlank()) {
            Matcher matcher = MEASUREMENT.matcher(base);
            if (!matcher.find()) {
                throw new IllegalArgumentException("InfluxDB split query must contain a measurement after FROM.");
            }
            String measurement = "\"" + split.measurement().replace("\"", "\\\"") + "\"";
            return matcher.replaceFirst(Matcher.quoteReplacement(matcher.group(1) + measurement));
        }
        if (split.rangeStart().isBlank()) {
            return base;
        }
        String upperBound = split.endInclusive() ? " <= " : " < ";
        return appendPredicate(base, config.splitField() + " >= " + splitLiteral(split.rangeStart()) + " and "
                + config.splitField() + upperBound + splitLiteral(split.rangeEnd()));
    }

    private String splitLiteral(String value) {
        if (config.cursorType() == InfluxDbSourceConfig.CursorType.TIMESTAMP && config.splitField().equalsIgnoreCase("time")) {
            // Checkpointed timestamp boundaries are milliseconds, independent of the response epoch.
            return quote(Instant.ofEpochMilli(Long.parseLong(value)).toString());
        }
        return value;
    }

    private String cursorLiteral(String value) {
        return switch (config.cursorType()) {
            case LONG -> Long.toString(Long.parseLong(value));
            case DOUBLE -> Double.toString(Double.parseDouble(value));
            case STRING -> quote(value);
            case TIMESTAMP -> {
                try {
                    yield quote(Instant.parse(value).toString());
                } catch (DateTimeParseException numericCursor) {
                    yield quote(InfluxDbResultDecoder.instant(Long.parseLong(value), config.epoch()).toString());
                }
            }
        };
    }

    private static String quote(String value) {
        return "'" + value.replace("'", "\\'") + "'";
    }

    private static String appendPredicate(String sql, String predicate) {
        String lower = sql.toLowerCase(Locale.ROOT);
        int offset = sql.length();
        for (String clause : List.of(" group by ", " order by ", " limit ", " slimit ", " tz(")) {
            int index = lower.indexOf(clause);
            if (index >= 0) {
                offset = Math.min(index, offset);
            }
        }
        String operator = lower.substring(0, offset).contains(" where ") ? " and " : " where ";
        return sql.substring(0, offset).trim() + operator + predicate + sql.substring(offset);
    }
}
