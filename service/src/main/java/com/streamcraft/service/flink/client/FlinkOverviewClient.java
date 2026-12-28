package com.streamcraft.service.flink.client;

import java.util.Map;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestTemplate;

public class FlinkOverviewClient {

    private final RestTemplate restTemplate;

    public FlinkOverviewClient(RestTemplate restTemplate) {
        this.restTemplate = restTemplate;
    }

    public FlinkOverviewResponse fetchOverview(String jobManagerUrl) {
        return fetchOverview(jobManagerUrl, Map.of());
    }

    public FlinkOverviewResponse fetchOverview(String jobManagerUrl, Map<String, String> headers) {
        HttpHeaders requestHeaders = new HttpHeaders();
        requestHeaders.setAll(headers);
        String normalizedUrl = jobManagerUrl.endsWith("/")
                ? jobManagerUrl.substring(0, jobManagerUrl.length() - 1)
                : jobManagerUrl;
        ResponseEntity<FlinkOverviewResponse> response = restTemplate.exchange(
                normalizedUrl + "/overview",
                HttpMethod.GET,
                new HttpEntity<>(requestHeaders),
                FlinkOverviewResponse.class);
        return response.getBody();
    }
}
