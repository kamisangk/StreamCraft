package com.streamcraft.service.flink.config;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.flink.client.CorePreviewClient;
import com.streamcraft.service.flink.client.CoreSubmissionClient;
import com.streamcraft.service.flink.client.FlinkJobControlClient;
import com.streamcraft.service.flink.client.FlinkOverviewClient;
import com.streamcraft.service.flink.client.FlinkTargetConnections;
import com.streamcraft.service.flink.client.LocalCorePreviewClient;
import com.streamcraft.service.flink.client.LocalCoreProcessClient;
import com.streamcraft.service.flink.service.CompositeFlinkJobGateway;
import com.streamcraft.service.flink.service.MergedRuntimeTargetValidationGateway;
import com.streamcraft.service.pipeline.client.FlinkJobGateway;
import com.streamcraft.service.pipeline.client.FlinkMetricsClient;
import com.streamcraft.service.runtime.client.RuntimeTargetValidationGateway;
import com.streamcraft.service.runtime.service.FlinkConnections;
import com.streamcraft.service.runtime.service.FlinkRuntimeTargetService;
import com.streamcraft.service.security.InternalAccessProperties;
import com.streamcraft.shared.flink.FlinkEndpoint;
import java.io.IOException;
import java.net.http.HttpClient;
import javax.net.ssl.SSLContext;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.DefaultResponseErrorHandler;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.RestTemplate;

@Configuration
@EnableConfigurationProperties(FlinkGatewayProperties.class)
public class FlinkClientConfiguration {

    @Bean
    RestTemplate flinkRestTemplate(RestTemplateBuilder builder, FlinkGatewayProperties properties) {
        return createClient(builder, properties, null);
    }

    public static RestTemplate createClient(RestTemplateBuilder builder, FlinkGatewayProperties properties, SSLContext ssl) {
        HttpClient.Builder client = HttpClient.newBuilder().connectTimeout(properties.getConnectTimeout());
        if (ssl != null) client.sslContext(ssl);
        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(client.build());
        requestFactory.setReadTimeout(properties.getReadTimeout());
        // Never propagate error pages or reason phrases that could echo request headers.
        return builder.requestFactory(() -> requestFactory).errorHandler(new DefaultResponseErrorHandler() {
            @Override
            public void handleError(ClientHttpResponse response) throws IOException {
                var status = response.getStatusCode();
                if (status.is4xxClientError()) throw new HttpClientErrorException(status);
                throw new HttpServerErrorException(status);
            }
        }).build();
    }

    @Bean
    FlinkTargetConnections flinkTargetConnections(@Lazy FlinkRuntimeTargetService targets, @Lazy FlinkConnections connections) {
        return url -> {
            var target = targets.requireTarget();
            if (!FlinkEndpoint.parse(url).equals(FlinkEndpoint.parse(target.getJobManagerUrl()))) {
                throw new IllegalStateException("Flink target changed. Reload the current target.");
            }
            return connections.resolve(target);
        };
    }

    @Bean
    FlinkOverviewClient flinkOverviewClient(RestTemplate flinkRestTemplate) {
        return new FlinkOverviewClient(flinkRestTemplate);
    }

    @Bean
    FlinkJobControlClient flinkJobControlClient(RestTemplate flinkRestTemplate, FlinkTargetConnections connections) {
        return new FlinkJobControlClient(flinkRestTemplate, connections);
    }

    @Bean
    FlinkMetricsClient flinkMetricsClient(RestTemplate flinkRestTemplate, @Lazy FlinkConnections connections) {
        return new FlinkMetricsClient(flinkRestTemplate, connections);
    }

    @Bean
    CoreSubmissionClient coreSubmissionClient(FlinkTargetConnections connections) {
        return new LocalCoreProcessClient(connections);
    }

    @Bean
    CorePreviewClient corePreviewClient() {
        return new LocalCorePreviewClient();
    }

    @Bean
    FlinkJobGateway flinkJobGateway(
            CoreSubmissionClient coreSubmissionClient,
            CorePreviewClient corePreviewClient,
            FlinkJobControlClient flinkJobControlClient,
            FlinkGatewayProperties properties,
            InternalAccessProperties internalAccessProperties) {
        return new CompositeFlinkJobGateway(
                coreSubmissionClient,
                corePreviewClient,
                flinkJobControlClient,
                properties,
                internalAccessProperties);
    }

    @Bean
    RuntimeTargetValidationGateway clusterValidationGateway(FlinkOverviewClient flinkOverviewClient, @Lazy UiMessageService messages) {
        return new MergedRuntimeTargetValidationGateway(flinkOverviewClient, messages);
    }
}
