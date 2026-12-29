package p0;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;

import java.net.InetSocketAddress;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static p0.ModelProbe.*;

public class MockContracts {
    enum Scenario { VALID, WRITE, WRONG_SCOPE, MALFORMED, EXTRA_FIELD, TIMEOUT }

    public static void main(String[] args) throws Exception {
        for (Scenario scenario : Scenario.values()) {
            verify(scenario);
            System.out.println("PASS loopback " + scenario);
        }
    }

    static void verify(Scenario scenario) throws Exception {
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/chat/completions", exchange -> {
            try (exchange) {
                requests.add(JSON.readTree(exchange.getRequestBody()));
                if (scenario == Scenario.TIMEOUT) {
                    // Hold headers until the client deadline expires.
                    Thread.sleep(1500);
                    return;
                }
                boolean first = requests.size() == 1;
                var message = JSON.createObjectNode().put("role", "assistant");
                if (first) {
                    var function = message.putArray("tool_calls").addObject().put("id", "t1")
                            .put("type", "function").putObject("function");
                    function.put("name", scenario == Scenario.WRITE ? "deploy" : "readState");
                    function.put("arguments", JSON.writeValueAsString(Map.of("pipeline",
                            scenario == Scenario.WRONG_SCOPE ? "private" : "orders")));
                } else {
                    var plan = JSON.valueToTree(EXPECTED);
                    if (scenario == Scenario.EXTRA_FIELD) ((com.fasterxml.jackson.databind.node.ObjectNode) plan).put("deploy", true);
                    message.put("content", scenario == Scenario.MALFORMED ? "{" : plan.toString());
                }
                var choice = Map.of("index", 0, "finish_reason", first ? "tool_calls" : "stop", "message", message);
                byte[] body = JSON.writeValueAsBytes(Map.of("id", "demo", "object", "chat.completion", "created", 12345,
                        "model", "mock", "choices", List.of(choice)));
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
        try {
            var timeout = scenario == Scenario.TIMEOUT ? Duration.ofMillis(400) : Duration.ofSeconds(5);
            var endpoint = new Endpoint("http://127.0.0.1:" + server.getAddress().getPort() + "/v1", "mock", "mock", timeout);
            try {
                require(EXPECTED.equals(exercise(endpoint)) && scenario == Scenario.VALID);
            } catch (Rejected e) {
                require(scenario == Scenario.WRITE || scenario == Scenario.WRONG_SCOPE);
            } catch (JsonProcessingException e) {
                require(scenario == Scenario.MALFORMED || scenario == Scenario.EXTRA_FIELD);
            } catch (RuntimeException e) {
                Throwable cause = e;
                while (cause.getCause() != null) cause = cause.getCause();
                if (scenario != Scenario.TIMEOUT || !(cause instanceof HttpTimeoutException)) throw e;
            }
            boolean second = scenario == Scenario.VALID || scenario == Scenario.EXTRA_FIELD || scenario == Scenario.MALFORMED;
            require(requests.size() == (second ? 2 : 1));
            var first = requests.get(0);
            require(QUESTION.equals(first.at("/messages/0/content").asText()));
            require(first.path("tools").size() == 1 && "readState".equals(first.at("/tools/0/function/name").asText()));
            require(first.at("/tools/0/function/strict").asBoolean());
            if (second) {
                var reply = requests.get(1);
                require(!reply.has("tools") && "UNKNOWN".equals(reply.at("/messages/2/content").asText()));
                require("t1".equals(reply.at("/messages/2/tool_call_id").asText()));
                var format = reply.path("response_format");
                require("json_schema".equals(format.path("type").asText()) && format.at("/json_schema/strict").asBoolean());
                var schema = format.at("/json_schema/schema");
                require(!schema.path("additionalProperties").asBoolean(true) && schema.path("required").size() == 4);
                require(schema.path("properties").has("observed"));
            }
        } finally {
            server.stop(0);
        }
    }

    private static void require(boolean condition) {
        if (!condition) throw new AssertionError("Model contract violated");
    }
}
