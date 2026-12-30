package com.streamcraft.service.ai.model;

import com.streamcraft.service.ai.draft.DraftIntent;
import dev.langchain4j.model.openai.OpenAiChatModel;
import jakarta.annotation.PreDestroy;
import org.springframework.core.env.Environment;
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
final class LangChainModelGateway implements ModelGateway {
    private static final String PREFIX = "streamcraft.ai.model.";
    private static final Set<String> STATES = Set.of("UNKNOWN", "INITIALIZING", "CREATED", "RUNNING", "FAILING",
            "FAILED", "CANCELLING", "CANCELED", "FINISHED", "RESTARTING", "SUSPENDED", "RECONCILING");
    private final ThreadPoolExecutor workers = new ThreadPoolExecutor(0, 2, 30, TimeUnit.SECONDS,
            new SynchronousQueue<>(), task -> {
                Thread thread = new Thread(task, "status-model");
                thread.setDaemon(true);
                return thread;
            });
    private final OpenAiChatModel model;
    private final int timeoutMs;
    private volatile String health;

    LangChainModelGateway(Environment env) {
        if (!Boolean.parseBoolean(env.getProperty("streamcraft.ai.enabled"))
                || !Boolean.parseBoolean(env.getProperty(PREFIX + "enabled"))) {
            model = null;
            timeoutMs = 0;
            health = "DISABLED";
            return;
        }
        int budget = 0;
        OpenAiChatModel configured = null;
        try {
            budget = Integer.parseInt(env.getProperty(PREFIX + "timeout-ms", "3000"));
            URI base = URI.create(env.getRequiredProperty(PREFIX + "base-url"));
            String name = env.getRequiredProperty(PREFIX + "name");
            String key = env.getRequiredProperty(PREFIX + "api-key");
            boolean mock = "http".equals(base.getScheme()) && "127.0.0.1".equals(base.getHost());
            if ((mock || "https".equals(base.getScheme())) && base.getHost() != null && base.getUserInfo() == null
                    && base.getQuery() == null && base.getFragment() == null && !name.isBlank() && !key.isBlank()
                    && budget >= 100 && budget <= 10000) {
                Duration timeout = Duration.ofMillis(budget);
                configured = OpenAiChatModel.builder().baseUrl(base.toString()).apiKey(key).modelName(name)
                        .httpClientBuilder(new BoundedModelTransport(timeout)).timeout(timeout)
                        .maxTokens(48).maxRetries(0).logRequests(false).logResponses(false).build();
            }
        } catch (RuntimeException ignored) {
            // Invalid optional configuration must not block startup or reach the logs.
        }
        model = configured;
        timeoutMs = budget;
        health = model == null ? "UNCONFIGURED" : "READY";
    }

    @Override
    public String health() {
        return health;
    }

    @Override
    public Result explain(Facts facts, Locale locale) {
        if (model == null) {
            return new Result(health, null);
        }
        if (facts == null || facts.rawState() == null || !STATES.contains(facts.rawState())
                || facts.availableMetrics() < 0 || facts.totalMetrics() < facts.availableMetrics()) {
            return new Result("INVALID_FACTS", null);
        }
        return request("Choose one monitoring caveat. Reply only with UNKNOWN_STATE "
                + "if state is UNKNOWN, METRIC_GAP if some metrics are missing, or SNAPSHOT for a point-in-time "
                + "observation. State=" + facts.rawState() + ", metrics available="
                + facts.availableMetrics() + "/" + facts.totalMetrics(), choice -> render(choice, facts, locale));
    }

    @Override
    public Proposal plan(DraftIntent intent, Locale locale) {
        if (model == null) return new Proposal(health, null);
        String prompt = "Interpret these business terms in order. Return only one JSON object with exactly two "
                + "string properties. action is CREATE for Kafka JSON orders where amount at least the threshold "
                + "goes to MySQL and remaining records to Kafka, or THRESHOLD for changing a filter threshold. "
                + "threshold is the plain decimal string. If unclear or any other operation return {}. Terms: "
                + intent.terms();
        var result = request(prompt, choice -> intent.accepts(choice) ? "OK" : null);
        return new Proposal(result.code(), "OK".equals(result.code()) ? intent.plan() : null);
    }

    private Result request(String prompt, Function<String, String> validate) {
        Future<String> request;
        try {
            request = workers.submit(() -> model.chat(prompt));
        } catch (RejectedExecutionException busy) {
            return new Result("BUSY", null);
        }
        try {
            // Includes SDK processing and the response body, even when only headers arrive on time.
            String choice = request.get(timeoutMs, TimeUnit.MILLISECONDS);
            String explanation = validate.apply(choice);
            if (explanation == null) return recordResult("INVALID_RESPONSE", null);
            // Only validated monitoring codes may be retained for later localization.
            String caveat = "METRIC_GAP".equals(choice) || "SNAPSHOT".equals(choice) ? choice : null;
            health = "OK";
            return new Result("OK", explanation, caveat);
        } catch (TimeoutException timeout) {
            request.cancel(true);
            return recordResult("TIMEOUT", null);
        } catch (InterruptedException interrupted) {
            request.cancel(true);
            Thread.currentThread().interrupt();
            return recordResult("UNAVAILABLE", null);
        } catch (ExecutionException failure) {
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof BoundedModelTransport.TransportFailure transport) {
                    return recordResult(transport.code, null);
                }
            }
            return recordResult("UNAVAILABLE", null);
        }
    }

    private Result recordResult(String code, String explanation) {
        health = code;
        return new Result(code, explanation);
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
