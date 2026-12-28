package com.streamcraft.core.submission;

import com.streamcraft.shared.flink.FlinkEndpoint;
import java.net.URI;
import java.util.ServiceLoader;
import java.util.regex.Pattern;
import org.apache.flink.api.common.JobID;
import org.apache.flink.client.deployment.StandaloneClusterId;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.SecurityOptions;
import org.apache.flink.runtime.io.network.netty.OutboundChannelHandlerFactory;
import org.apache.flink.runtime.jobgraph.JobGraph;

public final class FlinkSubmissionClient {
    private static final Pattern HEADER = Pattern.compile("[!#$%&'*+.^_`|~A-Za-z0-9-]+:[!-~][ -~]*");
    private final Configuration configuration;

    public FlinkSubmissionClient(String baseUrl) {
        configuration = configurationFor(FlinkEndpoint.parse(baseUrl));
        // Flink reads this variable itself and logs malformed lines verbatim.
        String headers = System.getenv("FLINK_REST_CLIENT_HEADERS");
        if (headers != null && !headers.isEmpty()) {
            for (String line : headers.split("\n")) {
                if (!HEADER.matcher(line).matches()) {
                    throw new IllegalArgumentException("Invalid Flink REST client header.");
                }
            }
        }
        if (ServiceLoader.load(OutboundChannelHandlerFactory.class).stream()
                .noneMatch(provider -> provider.type() == FlinkSubmissionChannelFactory.class)) {
            throw new IllegalStateException("Missing Flink submission channel provider.");
        }
    }

    static Configuration configurationFor(URI endpoint) {
        boolean https = endpoint.getScheme().equals("https");
        int defaultPort = https ? 443 : 80;
        int port = endpoint.getPort() == -1 ? defaultPort : endpoint.getPort();
        Configuration configuration = new Configuration();
        configuration.set(RestOptions.ADDRESS, endpoint.getHost());
        configuration.set(RestOptions.PORT, port);
        configuration.set(RestOptions.PATH, endpoint.getRawPath());
        // Flink 2.2 takes the TLS peer name and port from the JobManager URL.
        configuration.set(JobManagerOptions.ADDRESS, endpoint.getHost());
        configuration.set(JobManagerOptions.PORT, port);
        configuration.set(SecurityOptions.SSL_REST_ENABLED, https);
        configuration.set(FlinkSubmissionChannelFactory.SUBMISSION, true);
        return configuration;
    }

    public JobID submit(JobGraph jobGraph) throws Exception {
        try (RestClusterClient<StandaloneClusterId> client =
                     new RestClusterClient<>(configuration, StandaloneClusterId.getInstance())) {
            return client.submitJob(jobGraph).get();
        }
    }
}
