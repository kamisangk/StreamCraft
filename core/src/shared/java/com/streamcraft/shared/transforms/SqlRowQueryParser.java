package com.streamcraft.shared.transforms;

import com.streamcraft.shared.fields.FieldPathSupport;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Compiles the single-row SELECT grammar directly to field lookups and fixed scalar operations. */
final class SqlRowQueryParser {
    private static final Pattern TOKEN = Pattern.compile(
            "\\s++|[\\p{L}_][\\p{L}\\p{N}_]*+|[0-9]++(?:\\.[0-9]++)?|"
            + "'(?:[^']++|'')*+'|\"(?:[^\"]++|\"\")*+\"|`(?:[^`]++|``)*+`|"
            + "<>|!=|>=|<=|\\|\\||[()*,.+/%;=<>-]");
    private static final Set<String> RESERVED = Set.of("SELECT", "FROM", "WHERE", "AS", "AND", "OR", "NOT", "IS",
            "TRUE", "FALSE", "NULL", "CASE", "WHEN", "THEN", "ELSE", "END", "DISTINCT", "UNION", "JOIN", "INTO",
            "GROUP", "BY", "ORDER", "HAVING", "LIMIT", "IN", "BETWEEN", "LIKE", "ALL", "EXISTS");
    private static final Expression NULL = fields -> null;
    private final Matcher matcher;
    private String token;
    private int depth;
    private int expressionTokens;

    SqlRowQueryParser(String query) {
        if (query.length() > 32768) {
            throw new IllegalArgumentException("SQL_TRANSFORM query exceeds 32768 characters.");
        }
        matcher = TOKEN.matcher(query);
        advance();
    }

    SqlTransformConfig.Query parse() {
        expect("SELECT");
        boolean includeAll = take("*");
        List<Projection> columns = new ArrayList<>();
        Set<String> names = new HashSet<>();
        if (!includeAll || take(",")) {
            do {
                expressionTokens = 0;
                Expression expression = expression(1);
                String name;
                if (take("AS") || isIdentifier()) {
                    name = identifier();
                } else if (expression instanceof Field field) {
                    name = field.name();
                } else {
                    throw error("computed columns require an alias");
                }
                if (!names.add(name)) {
                    throw error("duplicate output column " + name);
                }
                columns.add(new Projection(name, expression));
            } while (take(","));
        }
        expect("FROM");
        expect("input");
        expressionTokens = 0;
        Expression condition = take("WHERE") ? expression(1) : fields -> true;
        take(";");
        if (!token.isEmpty()) {
            throw error("expected a single SELECT ... FROM input [WHERE ...]");
        }
        return fields -> {
            if (!Boolean.TRUE.equals(SqlRowValues.bool(condition.evaluate(fields)))) {
                return null;
            }
            Map<String, Object> result = includeAll ? new LinkedHashMap<>(fields) : new LinkedHashMap<>();
            for (Projection column : columns) {
                result.put(column.name(), column.expression().evaluate(fields));
            }
            return result;
        };
    }

    // Higher precedence binds more tightly. NOT binds below comparisons and above AND.
    private static int precedence(String operator) {
        return switch (operator) {
            case "OR" -> 1;
            case "AND" -> 2;
            case "=", "<>", "!=", ">", "<", ">=", "<=", "IS", "IN", "BETWEEN", "NOT" -> 3;
            case "+", "-", "||" -> 4;
            case "*", "/", "%" -> 5;
            default -> 0;
        };
    }

    private Expression expression(int minimum) {
        if (++depth > 64) {
            throw error("expression nesting exceeds 64 levels");
        }
        Expression left = primary();
        boolean compared = false;
        while (precedence(keyword()) >= minimum) {
            String operator = keyword();
            int binding = precedence(operator);
            if (binding == 3) {
                if (compared) {
                    throw error("use AND between comparisons");
                }
                compared = true;
            }
            advance();
            left = switch (operator) {
                case "IS" -> isNull(left);
                case "IN" -> inList(left);
                case "BETWEEN" -> between(left);
                case "NOT" -> {
                    if (take("IN")) {
                        yield negate(inList(left));
                    }
                    expect("BETWEEN");
                    yield negate(between(left));
                }
                default -> binary(left, operator, expression(binding + 1));
            };
        }
        depth--;
        return left;
    }

    private Expression primary() {
        if (take("(")) {
            Expression inner = expression(1);
            expect(")");
            return inner;
        }
        if (take("NOT")) {
            return negate(expression(3));
        }
        if (take("-")) {
            return binary(fields -> BigDecimal.ZERO, "-", expression(6));
        }
        if (take("CASE")) {
            return caseExpression();
        }
        if (take("NULL")) {
            return NULL;
        }
        if (take("TRUE")) {
            return fields -> true;
        }
        if (take("FALSE")) {
            return fields -> false;
        }
        if (token.startsWith("'")) {
            String value = unquote(token);
            advance();
            return fields -> value;
        }
        if (!token.isEmpty() && Character.isDigit(token.charAt(0))) {
            BigDecimal value = new BigDecimal(token);
            advance();
            return fields -> value;
        }
        String name = identifier();
        if (take("(")) {
            return function(name.toUpperCase(Locale.ROOT));
        }
        if (name.equalsIgnoreCase("input") && take(".")) {
            name = identifier();
        }
        StringBuilder path = new StringBuilder(name);
        while (take(".")) {
            path.append('.').append(identifier());
        }
        return new Field(path.toString());
    }

    private Expression function(String name) {
        if (name.equals("CAST")) {
            Expression value = expression(1);
            expect("AS");
            String type = identifier().toUpperCase(Locale.ROOT);
            expect(")");
            return SqlRowValues.cast(value, type);
        }
        List<Expression> arguments = expressionList();
        if (name.equals("COALESCE")) {
            return fields -> {
                for (Expression argument : arguments) {
                    Object value = argument.evaluate(fields);
                    if (value != null) {
                        return value;
                    }
                }
                return null;
            };
        }
        return SqlRowValues.function(name, arguments);
    }

    private Expression caseExpression() {
        Expression selector = keyword().equals("WHEN") ? null : expression(1);
        List<Branch> branches = new ArrayList<>();
        expect("WHEN");
        do {
            Expression test = expression(1);
            expect("THEN");
            branches.add(new Branch(test, expression(1)));
        } while (take("WHEN"));
        Expression fallback = take("ELSE") ? expression(1) : NULL;
        expect("END");
        return fields -> {
            Object target = selector == null ? null : selector.evaluate(fields);
            for (Branch branch : branches) {
                Object test = branch.test().evaluate(fields);
                Boolean matches = selector == null ? SqlRowValues.bool(test) : SqlRowValues.equal(target, test);
                if (Boolean.TRUE.equals(matches)) {
                    return branch.result().evaluate(fields);
                }
            }
            return fallback.evaluate(fields);
        };
    }

    private static Expression binary(Expression left, String operator, Expression right) {
        return fields -> {
            Object first = left.evaluate(fields);
            if (operator.equals("AND") && Boolean.FALSE.equals(first)) {
                return false;
            }
            if (operator.equals("OR") && Boolean.TRUE.equals(first)) {
                return true;
            }
            return SqlRowValues.binary(first, operator, right.evaluate(fields));
        };
    }

    private static Expression negate(Expression value) {
        return fields -> {
            Boolean result = SqlRowValues.bool(value.evaluate(fields));
            return result == null ? null : !result;
        };
    }

    private Expression isNull(Expression value) {
        boolean negated = take("NOT");
        expect("NULL");
        return fields -> (value.evaluate(fields) == null) != negated;
    }

    private Expression inList(Expression left) {
        expect("(");
        List<Expression> choices = expressionList();
        return fields -> {
            Object value = left.evaluate(fields);
            boolean unknown = false;
            for (Expression choice : choices) {
                Boolean match = SqlRowValues.equal(value, choice.evaluate(fields));
                if (Boolean.TRUE.equals(match)) {
                    return true;
                }
                unknown |= match == null;
            }
            return unknown ? null : false;
        };
    }

    private List<Expression> expressionList() {
        List<Expression> values = new ArrayList<>();
        do {
            values.add(expression(1));
        } while (take(","));
        expect(")");
        return values;
    }

    private Expression between(Expression value) {
        Expression lower = expression(4);
        expect("AND");
        Expression upper = expression(4);
        return fields -> {
            Object current = value.evaluate(fields);
            Object min = SqlRowValues.binary(current, ">=", lower.evaluate(fields));
            Object max = SqlRowValues.binary(current, "<=", upper.evaluate(fields));
            return SqlRowValues.binary(min, "AND", max);
        };
    }

    private String identifier() {
        if (!isIdentifier()) {
            throw error("expected a field name or identifier");
        }
        String value = token.startsWith("\"") || token.startsWith("`") ? unquote(token) : token;
        if (value.isBlank()) {
            throw error("empty identifier");
        }
        advance();
        return value;
    }

    private boolean isIdentifier() {
        return !token.isEmpty() && !RESERVED.contains(keyword())
                && (Character.isLetter(token.codePointAt(0)) || token.startsWith("_")
                || token.startsWith("\"") || token.startsWith("`"));
    }

    private static String unquote(String text) {
        String quote = text.substring(0, 1);
        return text.substring(1, text.length() - 1).replace(quote + quote, quote);
    }

    private String keyword() {
        return token.toUpperCase(Locale.ROOT);
    }

    private void expect(String expected) {
        if (!take(expected)) {
            throw error("expected " + expected);
        }
    }

    private boolean take(String expected) {
        if (!expected.equalsIgnoreCase(token)) {
            return false;
        }
        advance();
        return true;
    }

    private void advance() {
        if (depth > 0 && ++expressionTokens > 512) {
            throw error("expression exceeds 512 tokens");
        }
        do {
            if (matcher.regionStart() == matcher.regionEnd()) {
                token = "";
                return;
            }
            if (!matcher.lookingAt()) {
                throw error("unexpected character or unterminated quote");
            }
            token = matcher.group();
            matcher.region(matcher.end(), matcher.regionEnd());
        } while (token.isBlank());
    }

    private IllegalArgumentException error(String message) {
        return new IllegalArgumentException("SQL_TRANSFORM query near position " + matcher.regionStart() + ": " + message);
    }

    @FunctionalInterface
    interface Expression {
        Object evaluate(Map<String, Object> fields);
    }

    private record Field(String name) implements Expression {
        public Object evaluate(Map<String, Object> fields) {
            return FieldPathSupport.lookup(fields, name).value();
        }
    }

    private record Projection(String name, Expression expression) {}
    private record Branch(Expression test, Expression result) {}
}
