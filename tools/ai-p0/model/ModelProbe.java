package p0;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.langchain4j.agent.tool.ToolSpecification;
import dev.langchain4j.data.message.ToolExecutionResultMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.request.ResponseFormat;
import dev.langchain4j.model.chat.request.ResponseFormatType;
import dev.langchain4j.model.chat.request.ToolChoice;
import dev.langchain4j.model.chat.request.json.JsonObjectSchema;
import dev.langchain4j.model.chat.request.json.JsonSchema;
import dev.langchain4j.model.openai.OpenAiChatModel;
import dev.langchain4j.model.output.FinishReason;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.time.Duration;
import java.util.List;

@Configuration(proxyBeanMethods = false)
public class ModelProbe {
    static final String QUESTION = "先查询模拟管道 orders 的状态，再生成从 Kafka 过滤到 MySQL 的草案，附上查询到的状态。";
    static final ObjectMapper JSON = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS);

    enum Operator { KAFKA_SOURCE, FILTER, MYSQL_SINK }
    enum State { RUNNING, UNKNOWN }
    record Plan(Operator source, Operator transform, Operator sink, State observed) {}
    static final Plan EXPECTED = new Plan(Operator.KAFKA_SOURCE, Operator.FILTER, Operator.MYSQL_SINK, State.UNKNOWN);

    private static final ToolSpecification READ = ToolSpecification.builder().name("readState")
            .description("Read synthetic pipeline state")
            .parameters(JsonObjectSchema.builder().addEnumProperty("pipeline", List.of("orders"))
                    .required("pipeline").additionalProperties(false).build()).build();
    private static final ResponseFormat FORMAT = ResponseFormat.builder().type(ResponseFormatType.JSON)
            .jsonSchema(JsonSchema.builder().name("Plan").rootElement(JsonObjectSchema.builder()
                    .addEnumProperty("source", List.of("KAFKA_SOURCE"))
                    .addEnumProperty("transform", List.of("FILTER"))
                    .addEnumProperty("sink", List.of("MYSQL_SINK"))
                    .addEnumProperty("observed", List.of("UNKNOWN", "RUNNING"))
                    .required("source", "transform", "sink", "observed").additionalProperties(false).build()).build()).build();

    record Endpoint(String url, String model, String key, Duration timeout) {
        @Override public String toString() { return "[redacted]"; }
    }

    @Bean
    OpenAiChatModel client(Endpoint endpoint) {
        return OpenAiChatModel.builder().baseUrl(endpoint.url()).apiKey(endpoint.key()).modelName(endpoint.model())
                .timeout(endpoint.timeout()).maxRetries(0).strictTools(true).strictJsonSchema(true)
                .logRequests(false).logResponses(false).build();
    }

    static final class Rejected extends RuntimeException {}

    static Plan exercise(Endpoint endpoint) throws Exception {
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(Endpoint.class, () -> endpoint);
            context.register(ModelProbe.class);
            context.refresh();
            var model = context.getBean(OpenAiChatModel.class);
            var question = UserMessage.from(QUESTION);
            var first = model.chat(ChatRequest.builder().messages(question).toolSpecifications(READ)
                    .toolChoice(ToolChoice.REQUIRED).build());
            var calls = first.aiMessage().toolExecutionRequests();
            if (first.finishReason() != FinishReason.TOOL_EXECUTION || calls.size() != 1) throw new Rejected();
            var call = calls.get(0);
            if (!"readState".equals(call.name()) || call.id() == null || call.id().isBlank()
                    || !JSON.createObjectNode().put("pipeline", "orders").equals(JSON.readTree(call.arguments()))) {
                throw new Rejected();
            }
            // Single authorized fixture. No database or runtime access.
            var result = ToolExecutionResultMessage.from(call, "UNKNOWN");
            var reply = model.chat(ChatRequest.builder().messages(question, first.aiMessage(), result)
                    .responseFormat(FORMAT).build());
            if (reply.finishReason() != FinishReason.STOP || reply.aiMessage().hasToolExecutionRequests()) throw new Rejected();
            Plan plan = JSON.readValue(reply.aiMessage().text(), Plan.class);
            if (!EXPECTED.equals(plan)) throw new Rejected();
            return plan;
        }
    }

    public static void main(String[] args) {
        if (!List.of(args).equals(List.of("--live"))) throw new IllegalArgumentException("Requires --live");
        String url = System.getenv("P0_BASE_URL");
        String key = System.getenv("P0_API_KEY");
        String model = System.getenv("P0_MODEL");
        if (url == null || url.isBlank() || key == null || key.isBlank() || model == null || model.isBlank()) {
            System.err.println("Missing endpoint configuration");
            System.exit(2);
        }
        try {
            URI uri = URI.create(url);
            if (!"https".equals(uri.getScheme()) || uri.getHost() == null || uri.getUserInfo() != null
                    || uri.getQuery() != null || uri.getFragment() != null) throw new Rejected();
            exercise(new Endpoint(uri.toString(), model, key, Duration.ofSeconds(30)));
            System.out.println("PASS authorized endpoint");
        } catch (Exception failure) {
            System.err.println("FAIL authorized endpoint: " + failure.getClass().getSimpleName());
            System.exit(1);
        }
    }
}
