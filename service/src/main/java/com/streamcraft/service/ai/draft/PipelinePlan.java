package com.streamcraft.service.ai.draft;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Closed plan schema. Each capability fixes the field, comparison, ports and supported operators. */
public record PipelinePlan(Action action, BigDecimal threshold) {
    public enum Action { CREATE, THRESHOLD }

    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    // Plain decimal literals only, bounded to the runtime expression parser's integer and precision limits.
    static final String NUMBER = "(0|[1-9][0-9]{0,8})(?:\\.[0-9]{1,6})?";
    private static final Pattern DECIMAL = Pattern.compile(NUMBER);
    private static final Pattern CONDITION = Pattern.compile("amount\\s*>=\\s*(?<value>" + NUMBER + ")");
    private static final Pattern CREATE = Pattern.compile(
            "(?:please |请)?(?:create |build |read |consume |从|创建|读取)?(?:orders? |订单)?(?:from )?"
            + "kafka *(?:中的?|的|读取)? *(?:orders? |订单)? *json *(?:orders?|订单|订单数据|数据)?"
            + "(?: *[,，:：;；]| *->| *→)? *(?:filter |where |过滤|筛选)? *(?:amount|金额) *"
            + "(?:>=|≥|at least|greater than or equal to|大于等于|大于或等于|不低于) *(?<value>" + NUMBER + ")"
            + " *[,，;；]? *(?:matched|matches|匹配的?|通过的?|满足条件的?)? *"
            + "(?:to |go to |into |->|→|写入|写到|进|到)? *mysql *[,，;；]? *(?:and )?"
            + "(?:rejected|otherwise|unmatched|others|else|其余|其他|否则|不匹配的?|未匹配的?|拒绝) *"
            + "(?:to |go to |into |->|→|写入|写到|进|到)? *kafka");
    private static final Pattern PATCH = Pattern.compile(
            "(?:please |请)?(?:change |set |update |raise |把|将|修改)?(?:the |过滤)?(?:amount |金额)?"
            + "(?:filter )?(?:threshold|阈值) *(?:(?:from |从) *(?<old>" + NUMBER + ") *)?"
            + "(?:to |改为|改成|调整为|设为|修改为|提高到|=|:|：) *(?<value>" + NUMBER + ")");

    public PipelinePlan {
        if (action == null || threshold == null || !DECIMAL.matcher(threshold.toString()).matches()) {
            throw new IllegalArgumentException();
        }
        threshold = new BigDecimal(threshold.stripTrailingZeros().toPlainString());
    }

    static PipelinePlan template(String instruction, String before) {
        if (instruction == null || instruction.length() > 1024) throw new IllegalArgumentException();
        String text = instruction.strip().replaceFirst("[.。]$", "").replaceAll("\\s+", " ");
        if (before == null) {
            Matcher create = CREATE.matcher(text.toLowerCase(java.util.Locale.ROOT));
            return create.matches() ? match(Action.CREATE, create) : null;
        }
        BigDecimal current = condition(before);
        Matcher patch = PATCH.matcher(text.toLowerCase(java.util.Locale.ROOT));
        if (!patch.matches()) {
            return CONDITION.matcher(text).matches() ? new PipelinePlan(Action.THRESHOLD, condition(text)) : null;
        }
        if (patch.group("old") != null && new BigDecimal(patch.group("old")).compareTo(current) != 0) {
            throw new IllegalArgumentException();
        }
        return match(Action.THRESHOLD, patch);
    }

    public static BigDecimal condition(String expression) {
        if (expression == null || expression.length() > 64) throw new IllegalArgumentException();
        return match(Action.THRESHOLD, CONDITION.matcher(expression.strip())).threshold();
    }

    private static PipelinePlan match(Action action, Matcher matcher) {
        if (!matcher.matches()) throw new IllegalArgumentException();
        return new PipelinePlan(action, new BigDecimal(matcher.group("value")));
    }

    public String expression() {
        return "amount >= " + threshold.toPlainString();
    }

    /** Model output is a proposal. Never accept changes to explicit user intent. */
    public boolean accepts(String response) {
        if (response == null || response.length() > 128) return false;
        try {
            var value = JSON.readTree(response);
            return value.isObject() && value.size() == 2 && action.name().equals(value.path("action").textValue())
                    && threshold.toPlainString().equals(value.path("threshold").textValue());
        } catch (IOException ignored) {
            return false;
        }
    }
}
