package com.streamcraft.core.config;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.streamcraft.core.cli.CoreCommandLineOptions;
import com.streamcraft.core.runtime.ExecutionMode;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class DeploymentDefinitionLoaderTestCase {
    @Test
    void loadsBareSnapshotWithUnchangedQueryAndTokenHeader() throws Exception {
        String path = "/api/pipelines/42/definition";
        String query = "deploymentId=878362aa-cca4-45eb-9738-7d7df5f6bc29";
        AtomicReference<String> requested = new AtomicReference<>();
        AtomicReference<String> header = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(path, exchange -> {
            requested.set(exchange.getRequestURI().toString());
            header.set(exchange.getRequestHeaders().getFirst("X-StreamCraft-Internal-Token"));
            byte[] body = """
                    {"pipelineId":"frozen", "nodes":[], "edges":[]}
                    """.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (var output = exchange.getResponseBody()) {
                output.write(body);
            }
        });
        server.start();
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + path + "?" + query;
            var options = new CoreCommandLineOptions(url, null, false, "test-internal", null, null,
                    false, null, ExecutionMode.RUN, null, null);
            assertEquals("frozen", new PipelineDefinitionLoader().load(options).pipelineId());
            assertEquals(path + "?" + query, requested.get());
            assertEquals("test-internal", header.get());
        } finally {
            server.stop(0);
        }
    }
}
