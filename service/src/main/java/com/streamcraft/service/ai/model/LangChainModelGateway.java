package com.streamcraft.service.ai.model;

import com.streamcraft.service.ai.draft.DraftIntent;
import com.streamcraft.service.ai.settings.AiConnectionTester;
import com.streamcraft.service.ai.settings.AiSettings;
import com.streamcraft.service.ai.settings.AiSettingsService;
import dev.langchain4j.model.openai.OpenAiChatModel;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.time.Duration;
import java.util.Locale;
import java.util.Set;
import java.util.function.Function;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
final class LangChainModelGateway implements ModelGateway, AiConnectionTester {
    private static final Set<String> STATES = Set.of("UNKNOWN", "INITIALIZING", "CREATED", "RUNNING", "FAILING",
            "FAILED", "CANCELLING", "CANCELED", "FINISHED", "RESTARTING", "SUSPENDED", "RECONCILING");
    private final ThreadPoolExecutor workers = new ThreadPoolExecutor(0, 2, 30, TimeUnit.SECONDS,
            new SynchronousQueue<>(), task -> {
                Thread thread = new Thread(task, "status-model");
                thread.setDaemon(true);
                return thread;
            });
    private final AiSettingsService settings;
    private Client active;

    LangChainModelGateway(AiSettingsService settings) {
        this.settings = settings;
    }

    private synchronized Client current() {
        AiSettings snapshot = settings.current();
        if (active == null || active.revision != snapshot.revision()) {
            active = new Client(snapshot, snapshot.enabled() && snapshot.modelEnabled());
        }
        return active;
    }

    // In-flight requests retain their own revision's health even after a settings change.
    private static final class Client {
        final long revision;
        final OpenAiChatModel model;
        final int timeoutMs;
        volatile String health;

        Client(AiSettings snapshot, boolean enabled) {
            revision = snapshot.revision();
            timeoutMs = snapshot.timeoutMs();
            model = enabled ? configure(snapshot) : null;
            health = !enabled ? "DISABLED" : model == null ? "UNCONFIGURED" : "READY";
        }
    }

    private static OpenAiChatModel configure(AiSettings snapshot) {
        try {
            int budget = snapshot.timeoutMs();
            URI base = URI.create(snapshot.baseUrl());
            String name = snapshot.modelName();
            String key = snapshot.apiKey();
            boolean mock = "http".equals(base.getScheme()) && "127.0.0.1".equals(base.getHost());
            if ((mock || "https".equals(base.getScheme())) && base.getHost() != null && base.getUserInfo() == null
                    && base.getQuery() == null && base.getFragment() == null && !name.isBlank() && !key.isBlank()
                    && budget >= 100 && budget <= 10000) {
                Duration timeout = Duration.ofMillis(budget);
                return OpenAiChatModel.builder().baseUrl(base.toString()).apiKey(key).modelName(name)
                        .httpClientBuilder(new BoundedModelTransport(timeout)).timeout(timeout)
                        .maxTokens(48).maxRetries(0).logRequests(false).logResponses(false).build();
            }
        } catch (RuntimeException ignored) {
            // Invalid optional configuration must not block startup or reach the logs.
        }
        return null;
    }

    @Override
    public boolean test(AiSettings candidate) {
        Client probe = new Client(candidate, true);
        if (probe.model == null) return false;
        Result result = request(probe, "Reply only SNAPSHOT. State=RUNNING, metrics available=0/0",
                choice -> "SNAPSHOT".equals(choice) ? choice : null);
        return "OK".equals(result.code());
    }

    @Override
    public String health() {
        return current().health;
    }

    @Override
    public Result explain(Facts facts, Locale locale) {
        Client client = current();
        if (client.model == null) {
            return new Result(client.health, null);
        }
        if (facts == null || facts.rawState() == null || !STATES.contains(facts.rawState())
                || facts.availableMetrics() < 0 || facts.totalMetrics() < facts.availableMetrics()) {
            return new Result("INVALID_FACTS", null);
        }
        return request(client, "Choose one monitoring caveat. Reply only with UNKNOWN_STATE "
                + "if state is UNKNOWN, METRIC_GAP if some metrics are missing, or SNAPSHOT for a point-in-time "
                + "observation. State=" + facts.rawState() + ", metrics available="
                + facts.availableMetrics() + "/" + facts.totalMetrics(), choice -> render(choice, facts, locale));
    }

    @Override
    public Proposal plan(DraftIntent intent, Locale locale) {
        Client client = current();
        if (client.model == null) return new Proposal(client.health, null);
        String prompt = "Interpret these business terms in order. Return only one JSON object with exactly two "
                + "string properties. action is CREATE for Kafka JSON orders where amount at least the threshold "
                + "goes to MySQL and remaining records to Kafka, or THRESHOLD for changing a filter threshold. "
                + "threshold is the plain decimal string. If unclear or any other operation return {}. Terms: "
                + intent.terms();
        var result = request(client, prompt, choice -> intent.accepts(choice) ? "OK" : null);
        return new Proposal(result.code(), "OK".equals(result.code()) ? intent.plan() : null);
    }

    private Result request(Client client, String prompt, Function<String, String> validate) {
        Future<String> request;
        try {
            request = workers.submit(() -> client.model.chat(prompt));
        } catch (RejectedExecutionException busy) {
            return new Result("BUSY", null);
        }
        try {
            // Includes SDK processing and the response body, even when only headers arrive on time.
            String choice = request.get(client.timeoutMs, TimeUnit.MILLISECONDS);
            String explanation = validate.apply(choice);
            if (explanation == null) return failure(client, "INVALID_RESPONSE");
            // Only validated monitoring codes may be retained for later localization.
            String caveat = "METRIC_GAP".equals(choice) || "SNAPSHOT".equals(choice) ? choice : null;
            client.health = "OK";
            return new Result("OK", explanation, caveat);
        } catch (TimeoutException timeout) {
            request.cancel(true);
            return failure(client, "TIMEOUT");
        } catch (InterruptedException interrupted) {
            request.cancel(true);
            Thread.currentThread().interrupt();
            return failure(client, "UNAVAILABLE");
        } catch (ExecutionException failure) {
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof BoundedModelTransport.TransportFailure transport) {
                    return failure(client, transport.code);
                }
            }
            return failure(client, "UNAVAILABLE");
        }
    }

    private static Result failure(Client client, String code) {
        client.health = code;
        return new Result(code, null);
    }

    private static String render(String choice, Facts facts, Locale locale) {
        boolean zh = locale != null && "zh".equals(locale.getLanguage());
        if ("UNKNOWN_STATE".equals(choice) && "UNKNOWN".equals(facts.rawState())) {
            return zh ? "当前无法确认作业状态。" : "The current job state could not be confirmed.";
        }
        if ("METRIC_GAP".equals(choice) && facts.availableMetrics() < facts.totalMetrics()) {
            return zh ? "部分指标缺失，不能将缺失值视为零。" : "Some metrics are missing. Missing values do not imply zero.";
        }
        if ("SNAPSHOT".equals(choice)) {
            return zh ? "单次观测无法反映持续变化趋势。" : "A single observation cannot establish a trend.";
        }
        return null;
    }

    @PreDestroy
    void shutdown() {
        workers.shutdownNow();
    }
}
