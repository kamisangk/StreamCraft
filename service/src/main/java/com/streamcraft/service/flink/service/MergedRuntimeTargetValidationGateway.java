package com.streamcraft.service.flink.service;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.flink.client.FlinkConnection;
import com.streamcraft.service.flink.client.FlinkOverviewClient;
import com.streamcraft.service.flink.client.FlinkOverviewResponse;
import com.streamcraft.service.runtime.client.RuntimeTargetValidationGateway;
import com.streamcraft.service.runtime.client.StandaloneValidationResponse;
import com.streamcraft.shared.flink.FlinkEndpoint;
import java.util.Map;
import javax.net.ssl.SSLException;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.ResourceAccessException;

public class MergedRuntimeTargetValidationGateway implements RuntimeTargetValidationGateway {

    private final FlinkOverviewClient flinkOverviewClient;
    private final UiMessageService messages;

    public MergedRuntimeTargetValidationGateway(FlinkOverviewClient flinkOverviewClient) {
        this(flinkOverviewClient, UiMessageService.englishFallback());
    }

    public MergedRuntimeTargetValidationGateway(FlinkOverviewClient flinkOverviewClient, UiMessageService messages) {
        this.flinkOverviewClient = flinkOverviewClient;
        this.messages = messages;
    }

    @Override
    public StandaloneValidationResponse validateStandalone(String jobManagerUrl) {
        return validateStandalone(jobManagerUrl, FlinkConnection.plain(Map.of()));
    }

    @Override
    public StandaloneValidationResponse validateStandalone(String jobManagerUrl, FlinkConnection connection) {
        try {
            String url = FlinkEndpoint.parse(jobManagerUrl).toString();
            FlinkOverviewResponse overview = flinkOverviewClient.fetchOverview(url, connection);
            if (overview == null || overview.flinkVersion() == null || overview.flinkVersion().isBlank()) {
                return failure(messages.get("runtimeTarget.connection.invalidCluster"));
            }
            return new StandaloneValidationResponse(
                    true,
                    "CONNECTED",
                    messages.get("runtimeTarget.connection.connected"),
                    overview.flinkVersion(),
                    overview.taskmanagers(),
                    overview.slotsTotal(),
                    overview.slotsAvailable());
        } catch (HttpStatusCodeException e) {
            return failure(switch (e.getStatusCode().value()) {
                case 401 -> messages.get("runtimeTarget.connection.unauthorized");
                case 403 -> messages.get("runtimeTarget.connection.forbidden");
                default -> messages.get("runtimeTarget.connection.http", e.getStatusCode().value());
            });
        } catch (ResourceAccessException e) {
            for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                if (cause instanceof SSLException) return failure(messages.get("runtimeTarget.connection.tls"));
                if (cause instanceof java.net.http.HttpTimeoutException || cause instanceof java.net.SocketTimeoutException) {
                    return failure(messages.get("runtimeTarget.connection.timeout"));
                }
            }
            return failure(messages.get("runtimeTarget.connection.unreachable"));
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (RuntimeException e) {
            return failure(messages.get("runtimeTarget.connection.unreachable"));
        }
    }

    private StandaloneValidationResponse failure(String message) {
        return new StandaloneValidationResponse(false, "UNREACHABLE", message, null, null, null, null);
    }
}
