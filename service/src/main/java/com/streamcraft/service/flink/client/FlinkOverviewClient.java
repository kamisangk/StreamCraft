package com.streamcraft.service.flink.client;

import java.util.Map;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.web.client.RestTemplate;

public class FlinkOverviewClient {

    private final RestTemplate restTemplate;

    public FlinkOverviewClient(RestTemplate restTemplate) {
        this.restTemplate = restTemplate;
    }

    public FlinkOverviewResponse fetchOverview(String jobManagerUrl) {
        return fetchOverview(jobManagerUrl, FlinkConnection.plain(Map.of()));
    }

    public FlinkOverviewResponse fetchOverview(String jobManagerUrl, FlinkConnection connection) {
        String normalizedUrl = jobManagerUrl.endsWith("/")
                ? jobManagerUrl.substring(0, jobManagerUrl.length() - 1)
                : jobManagerUrl;
        return connection.execute(headers -> connection.client(restTemplate).exchange(
                normalizedUrl + "/overview",
                HttpMethod.GET,
                new HttpEntity<>(FlinkConnection.httpHeaders(headers)),
                FlinkOverviewResponse.class).getBody());
    }
}
