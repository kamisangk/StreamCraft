package com.streamcraft.service.ai.draft;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/** Only fixed business terms and one decimal can cross the model boundary. */
public final class DraftIntent {
    private static final String COMMON = "please|the|a|this|of|for|amount|请|将|把|这个|的|金额|订单";
    private static final String CREATE = "orders|order|stream|events|data|read|from|consume|comes|incoming|use|"
            + "kafka|json|when|if|with|where|is|at|least|send|go|goes|write|route|into|to|back|and|mysql|"
            + "matched|matches|others|rest|remaining|otherwise|rejected|else|records|flow|all|return|"
            + "订单流|数据|来自|从|读取|至少|不低于|大于等于|匹配|写入|进入|进|发回|发到|发送到|到|去|剩下|其余|其他|否则";
    private static final String EDIT = "set|change|raise|adjust|move|increase|update|filter|threshold|limit|to|"
            + "过滤器|过滤|阈值|门槛|调到|改成|改为|提高到|设为|调整到|调整为";
    private static final Pattern SOURCE = vocabulary(CREATE);
    private static final Pattern PATCH = vocabulary(EDIT);
    private static final Set<String> REMAINDER = Set.of("others", "rest", "remaining", "otherwise", "rejected",
            "else", "剩下", "其余", "其他", "否则");
    private static final Set<String> CHANGE = Set.of("set", "change", "raise", "adjust", "move", "increase", "update",
            "调到", "改成", "改为", "提高到", "设为", "调整到", "调整为");

    private final String terms;
    private final PipelinePlan plan;

    private DraftIntent(String terms, PipelinePlan plan) {
        this.terms = terms;
        this.plan = plan;
    }

    private static Pattern vocabulary(String words) {
        return Pattern.compile("(?:" + words + "|" + COMMON + ")(?![a-z])|" + PipelinePlan.NUMBER
                + "|>=|≥|[ ,，;；。]");
    }

    static DraftIntent project(String instruction, boolean editing) {
        String text = instruction.strip().toLowerCase(Locale.ROOT).replaceFirst("[.]$", "");
        var lexer = (editing ? PATCH : SOURCE).matcher(text);
        List<String> terms = new ArrayList<>();
        int number = -1;
        for (int offset = 0; offset < text.length(); offset = lexer.end()) {
            if (!lexer.region(offset, text.length()).lookingAt() || terms.size() >= 48) throw new IllegalArgumentException();
            String word = lexer.group();
            if (" ,，;；。".contains(word)) continue;
            if (Character.isDigit(word.charAt(0))) {
                if (number != -1) throw new IllegalArgumentException();
                number = terms.size();
            }
            terms.add(word);
        }
        if (number < 1 || !(editing ? edit(terms, number) : create(terms, number))) throw new IllegalArgumentException();
        var action = editing ? PipelinePlan.Action.THRESHOLD : PipelinePlan.Action.CREATE;
        var plan = new PipelinePlan(action, new BigDecimal(terms.get(number)));
        terms.set(number, plan.threshold().toPlainString());
        return new DraftIntent(String.join(" ", terms), plan);
    }

    private static boolean edit(List<String> words, int number) {
        return number == words.size() - 1 && words.stream().filter(CHANGE::contains).count() == 1
                && words.stream().anyMatch(Set.of("threshold", "limit", "门槛", "阈值")::contains)
                && (CHANGE.contains(words.get(number - 1)) || "to".equals(words.get(number - 1)));
    }

    private static boolean create(List<String> words, int number) {
        int amount = words.indexOf("amount");
        if (amount < 0) amount = words.indexOf("金额");
        int mysql = words.indexOf("mysql");
        if (words.indexOf("kafka") < 0 || words.indexOf("kafka") >= amount || words.indexOf("json") < 0
                || words.indexOf("json") >= amount || amount >= number - 1 || mysql <= number
                || mysql != words.lastIndexOf("mysql") || words.lastIndexOf("kafka") != words.size() - 1
                || words.stream().filter("kafka"::equals).count() != 2) return false;
        String comparison = String.join(" ", words.subList(amount + 1, number));
        return Set.of("at least", "is at least", "至少", "不低于", "大于等于", ">=", "≥").contains(comparison)
                && words.subList(mysql + 1, words.size()).stream().anyMatch(REMAINDER::contains);
    }

    public String terms() { return terms; }
    public PipelinePlan plan() { return plan; }
    public boolean accepts(String response) { return plan.accepts(response); }
}
