package com.streamcraft.core.submission;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.shared.flink.FlinkEndpoint;
import com.streamcraft.shared.flink.FlinkTls;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ServiceLoader;
import java.util.regex.Pattern;
import javax.net.ssl.SSLContext;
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
        FlinkTls tls = readTls(System.getenv("STREAMCRAFT_FLINK_TLS_FILE"));
        configuration = configurationFor(FlinkEndpoint.parse(baseUrl), tls);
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

    private static FlinkTls readTls(String file) {
        if (file == null || file.isBlank()) return FlinkTls.none();
        try (var reader = Files.newBufferedReader(Path.of(file))) {
            FlinkTls tls = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readValue(reader, FlinkTls.class);
            if (tls != null) return tls;
        } catch (IOException | IllegalArgumentException ignored) {
            // Jackson errors can contain parts of the source, including credentials.
        }
        throw new IllegalArgumentException("Cannot read Flink TLS configuration.");
    }

    static Configuration configurationFor(URI endpoint, FlinkTls tls) {
        boolean https = endpoint.getScheme().equals("https");
        int defaultPort = https ? 443 : 80;
        int port = endpoint.getPort() == -1 ? defaultPort : endpoint.getPort();
        if (tls.enabled() && !https) {
            throw new IllegalArgumentException("Flink TLS requires an HTTPS JobManager URL.");
        }
        Configuration configuration = new SubmissionConfiguration(tls.enabled() ? tls.sslContext() : null);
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

    // RestClient.forUrl clones the configuration for HTTPS. Keep the per-client
    // context out of the serializable options passed through Flink.
    static final class SubmissionConfiguration extends Configuration {
        final transient SSLContext tls;

        SubmissionConfiguration(SSLContext tls) {
            this.tls = tls;
        }

        @Override
        public Configuration clone() {
            SubmissionConfiguration copy = new SubmissionConfiguration(tls);
            copy.addAll(this);
            return copy;
        }
    }

    public JobID submit(JobGraph jobGraph) throws Exception {
        try (RestClusterClient<StandaloneClusterId> client =
                     new RestClusterClient<>(configuration, StandaloneClusterId.getInstance())) {
            return client.submitJob(jobGraph).get();
        }
    }
}
