package com.streamcraft.service.flink.client;

import java.util.Map;
import org.springframework.http.HttpHeaders;

@FunctionalInterface
public interface FlinkTargetHeaders {
    Map<String, String> forCluster(String baseUrl);

    default HttpHeaders httpHeaders(String baseUrl) {
        HttpHeaders headers = new HttpHeaders();
        headers.setAll(forCluster(baseUrl));
        return headers;
    }
}
