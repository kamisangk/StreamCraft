package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.shared.doris.DorisSinkConfig;
import java.util.List;
import org.junit.jupiter.api.Test;

class DorisSinkTestCase extends WarehouseSinkFixture {
    private static final String LOAD_PATH = "/api/warehouse/orders/_stream_load";

    @Test
    void dorisReplaysPutAndAuthAcrossFrontendRedirectAndAcceptsPublishTimeout() throws Exception {
        try (Server backend = new Server(ok("{\"Status\":\"Publish Timeout\",\"NumberLoadedRows\":2}"));
             Server frontend = new Server(redirect(backend.url() + LOAD_PATH), ok("{\"Status\":\"Success\"}"))) {
            var sink = doris(config().put("fenodes", frontend.url()).put("labelPrefix", "events"));
            sink.invoke(entity(1), null);
            sink.invoke(entity(2), null);
            sink.snapshotState(null);
            Request first = frontend.requests.get(0);
            Request load = backend.requests.get(0);
            assertEquals("PUT", first.method());
            assertEquals("PUT", load.method());
            assertEquals(LOAD_PATH, load.uri().getPath());
            assertEquals(BASIC, load.headers().getFirst("Authorization"));
            assertEquals("100-Continue", load.headers().getFirst("Expect"));
            assertEquals("json", load.headers().getFirst("format"));
            assertEquals("true", load.headers().getFirst("read_json_by_line"));
            assertEquals("0", load.headers().getFirst("max_filter_ratio"));
            assertTrue(load.label().startsWith("events_"));
            assertEquals(first.label(), load.label());
            assertEquals(first.body(), load.body());
            assertEquals("{\"id\":1}\n{\"id\":2}\n", load.body());
            sink.invoke(entity(3), null);
            sink.close();
            assertEquals(2, frontend.requests.size());
            assertNotEquals(first.label(), frontend.requests.get(1).label());
        }
    }

    @Test
    void appliesStreamLoadOptionsAndRetainsLabelAcrossByteTriggeredRetries() throws Exception {
        try (Server server = new Server(error(503), ok("{\"Status\":\"Success\"}"))) {
            ObjectNode options = config().put("fenodes", server.url()).put("strictMode", true)
                    .put("loadTimeoutSeconds", 80).put("retryBackoffMillis", 0).put("maxBatchBytes", 9);
            options.putArray("fields").add("id");
            var sink = doris(options);
            sink.invoke(entity(1), null);
            assertEquals(2, server.requests.size());
            assertEquals(server.requests.get(0).label(), server.requests.get(1).label());
            assertEquals("true", server.requests.get(1).headers().getFirst("strict_mode"));
            assertEquals("80", server.requests.get(1).headers().getFirst("timeout"));
            sink.close();
            assertThrows(IllegalArgumentException.class, () -> DorisSinkConfig.parse(options.put("loadTimeoutSeconds", 0)));
        }
    }

    @Test
    void dorisRetriesWithSameLabelAcrossFrontendsAndRequiresFinishedDuplicate() throws Exception {
        try (Server first = new Server(error(503), duplicate("FINISHED"));
             Server second = new Server(duplicate("RUNNING"))) {
            var sink = doris(config().put("fenodes", first.url() + "," + second.url())
                    .put("batchSize", 1).put("maxRetries", 2));
            sink.invoke(entity(7), null);
            sink.close();
            Request initial = first.requests.get(0);
            assertEquals(initial.label(), first.requests.get(1).label());
            assertEquals(initial.label(), second.requests.get(0).label());
            assertEquals(initial.body(), second.requests.get(0).body());
        }
    }

    @Test
    void dorisRejectsMalformedResponsesPartialLoadsAndInvalidRedirectsWithoutRetry() throws Exception {
        for (Response response : List.of(ok("not json"), ok("{}"), ok("{\"Status\":\"Fail\"}"),
                ok("{\"Status\":\"Success\",\"NumberFilteredRows\":1}"),
                ok("{\"Status\":\"Success\",\"NumberLoadedRows\":0}"), duplicate("CANCELLED"),
                redirect("/other"), redirect("http://user:pw@127.0.0.1" + LOAD_PATH), new Response(307, "", null))) {
            try (Server server = new Server(response)) {
                var sink = doris(config().put("fenodes", server.url()));
                sink.invoke(entity(9), null);
                assertThrows(IllegalStateException.class, () -> sink.snapshotState(null));
                sink.close();
                assertEquals(1, server.requests.size());
            }
        }
    }

    @Test
    void parsesSeaTunnelEndpointsAndValidatesIdentifiersCredentialsAndLimits() {
        ObjectNode options = config();
        options.putArray("fenodes").add("fe1:8030").add("https://fe2:8030");
        var doris = DorisSinkConfig.parse(options);
        assertEquals(List.of("http://fe1:8030", "https://fe2:8030"), doris.fenodes());
        assertEquals(1024, doris.batchSize());
        assertEquals("streamcraft", doris.labelPrefix());
        assertFalse(doris.toString().contains("secret"));
        assertThrows(IllegalArgumentException.class, () -> DorisSinkConfig.parse(options.deepCopy().put("username", "")));
        assertThrows(IllegalArgumentException.class, () -> DorisSinkConfig.parse(options.deepCopy().put("labelPrefix", "a b")));
        assertThrows(IllegalArgumentException.class, () -> DorisSinkConfig.parse(options.deepCopy().put("batchSize", 0)));
        assertThrows(IllegalArgumentException.class, () -> DorisSinkConfig.parse(options.deepCopy().put("table", "../abc")));
    }

    private static WarehouseJsonSink doris(ObjectNode config) {
        var sink = new DorisSinkFactory.DorisSinkFunction(DorisSinkConfig.parse(config));
        sink.open(null);
        return sink;
    }

    private static Response duplicate(String status) {
        return ok("{\"Status\":\"Label Already Exists\",\"ExistingJobStatus\":\"" + status + "\"}");
    }

    private static Response redirect(String location) {
        return new Response(307, "", location);
    }
}
