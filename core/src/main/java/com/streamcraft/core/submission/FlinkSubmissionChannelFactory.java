package com.streamcraft.core.submission;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.SecurityOptions;
import org.apache.flink.runtime.io.network.netty.OutboundChannelHandlerFactory;
import org.apache.flink.runtime.rest.messages.job.JobSubmitResponseBody;
import org.apache.flink.runtime.rest.util.RestClientException;
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelHandler;
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelHandlerContext;
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelInboundHandlerAdapter;
import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.FullHttpResponse;
import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;
import org.apache.flink.shaded.netty4.io.netty.handler.ssl.SslHandler;
import org.apache.flink.util.ExceptionUtils;

/** Flink 2.2 installs these handlers after SSL and HTTP aggregation, before connecting. */
public final class FlinkSubmissionChannelFactory implements OutboundChannelHandlerFactory {
    static final ConfigOption<Boolean> SUBMISSION = ConfigOptions.key("streamcraft.flink.submission")
            .booleanType().defaultValue(false);

    @Override
    public int priority() {
        return 0;
    }

    @Override
    public Optional<ChannelHandler> createHandler(Configuration configuration) {
        if (!configuration.get(SUBMISSION)) {
            return Optional.empty();
        }
        if (!(configuration instanceof FlinkSubmissionClient.SubmissionConfiguration submission)) {
            throw new IllegalStateException("Missing Flink submission transport configuration.");
        }
        return Optional.of(new SubmissionHandler(SecurityOptions.isRestSSLEnabled(configuration), submission.tls));
    }

    private static final class SubmissionHandler extends ChannelInboundHandlerAdapter {
        private static final ObjectMapper MAPPER = new ObjectMapper();
        private final boolean https;
        private final SSLContext tls;

        private SubmissionHandler(boolean https, SSLContext tls) {
            this.https = https;
            this.tls = tls;
        }

        @Override
        public void handlerAdded(ChannelHandlerContext context) {
            if (!https) {
                return;
            }
            try {
                // SSL_VERIFY_HOSTNAME is ignored by Flink 2.2's REST transport.
                SslHandler original = context.pipeline().get(SslHandler.class);
                SSLEngine engine = original.engine();
                if (tls != null) {
                    engine = tls.createSSLEngine(engine.getPeerHost(), engine.getPeerPort());
                    engine.setUseClientMode(true);
                    engine.setEnabledProtocols(original.engine().getEnabledProtocols());
                    engine.setEnabledCipherSuites(original.engine().getEnabledCipherSuites());
                }
                SSLParameters parameters = engine.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                engine.setSSLParameters(parameters);
                if (tls != null) {
                    context.pipeline().replace(original, null, new SslHandler(engine));
                }
            } catch (RuntimeException failure) {
                // Netty can remove a failed handler and continue with the connection.
                context.close();
                throw failure;
            }
        }

        @Override
        public void channelRead(ChannelHandlerContext context, Object message) {
            if (message instanceof FullHttpResponse response && !isJobReceipt(response)) {
                // Gateways may echo credentials in an error body or reason phrase.
                // Flink logs both before completing the submission future.
                int code = response.status().code();
                response.release();
                context.fireExceptionCaught(new RestClientException(
                        "Flink job submission failed with HTTP " + code, HttpResponseStatus.valueOf(code)));
                return;
            }
            context.fireChannelRead(message);
        }

        private static boolean isJobReceipt(FullHttpResponse response) {
            int code = response.status().code();
            if (code < 200 || code >= 300) {
                return false;
            }
            try {
                JsonNode body = MAPPER.readTree(response.content().toString(StandardCharsets.UTF_8));
                return !body.has("errors") && body.path(JobSubmitResponseBody.FIELD_NAME_JOB_URL).isTextual();
            } catch (JsonProcessingException ignored) {
                return false;
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            // Flink retries IOExceptions, including certificate failures, for a full minute.
            if (ExceptionUtils.findThrowable(cause, SSLException.class).isPresent()) {
                context.fireExceptionCaught(new IllegalStateException("Flink TLS handshake failed."));
                return;
            }
            context.fireExceptionCaught(cause);
        }
    }
}
