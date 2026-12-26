package com.streamcraft.shared.transforms;

import com.streamcraft.shared.transforms.SqlRowQueryParser.Expression;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.List;
import java.util.Locale;
import java.util.function.Function;

/** SQL null, comparison and scalar function semantics shared by WHERE and projections. */
final class SqlRowValues {
    private SqlRowValues() {}

    static Boolean bool(Object value) {
        if (value == null || value instanceof Boolean) {
            return (Boolean) value;
        }
        throw new IllegalArgumentException("Expected a boolean expression.");
    }

    static Boolean equal(Object left, Object right) {
        if (left == null || right == null) {
            return null;
        }
        if (left instanceof Number && right instanceof Number) {
            return decimal(left).compareTo(decimal(right)) == 0;
        }
        return left.equals(right);
    }

    static Object binary(Object left, String operator, Object right) {
        if (operator.equals("AND") || operator.equals("OR")) {
            Boolean first = bool(left);
            Boolean second = bool(right);
            Boolean decisive = operator.equals("OR");
            if (decisive.equals(first) || decisive.equals(second)) {
                return decisive;
            }
            return first == null || second == null ? null : !decisive;
        }
        if (left == null || right == null) {
            return null;
        }
        return switch (operator) {
            case "=" -> equal(left, right);
            case "!=", "<>" -> !equal(left, right);
            case ">" -> compare(left, right) > 0;
            case ">=" -> compare(left, right) >= 0;
            case "<" -> compare(left, right) < 0;
            case "<=" -> compare(left, right) <= 0;
            case "+" -> decimal(left).add(decimal(right));
            case "-" -> decimal(left).subtract(decimal(right));
            case "*" -> decimal(left).multiply(decimal(right));
            case "/" -> decimal(left).divide(decimal(right), MathContext.DECIMAL128);
            case "%" -> decimal(left).remainder(decimal(right));
            case "||" -> left.toString() + right;
            default -> throw new IllegalArgumentException("Unsupported SQL operator " + operator);
        };
    }

    private static int compare(Object left, Object right) {
        if (left instanceof String text && right instanceof String other) {
            return text.compareTo(other);
        }
        if (left instanceof Number && right instanceof Number) {
            return decimal(left).compareTo(decimal(right));
        }
        throw new IllegalArgumentException("Comparison requires two numbers or two strings.");
    }

    private static BigDecimal decimal(Object value) {
        BigDecimal number = value instanceof BigDecimal precise ? precise : new BigDecimal(value.toString().strip());
        if (number.scale() < -32768 || number.scale() > 32768) {
            throw new IllegalArgumentException("Numeric scale out of range.");
        }
        return number;
    }

    static Expression cast(Expression value, String type) {
        Function<Object, Object> cast = switch (type) {
            case "STRING", "VARCHAR", "TEXT" -> Object::toString;
            case "INT", "INTEGER" -> input -> decimal(input).setScale(0, RoundingMode.DOWN).intValueExact();
            case "LONG", "BIGINT" -> input -> decimal(input).setScale(0, RoundingMode.DOWN).longValueExact();
            case "DECIMAL", "NUMERIC" -> SqlRowValues::decimal;
            case "DOUBLE" -> input -> {
                double result = decimal(input).doubleValue();
                if (!Double.isFinite(result)) {
                    throw new ArithmeticException("DOUBLE out of range.");
                }
                return result;
            };
            case "FLOAT" -> input -> {
                float result = decimal(input).floatValue();
                if (!Float.isFinite(result)) {
                    throw new ArithmeticException("FLOAT out of range.");
                }
                return result;
            };
            case "BOOL", "BOOLEAN" -> input -> switch (input.toString().strip().toUpperCase(Locale.ROOT)) {
                case "TRUE", "1" -> true;
                case "FALSE", "0" -> false;
                default -> throw new IllegalArgumentException("Invalid boolean value.");
            };
            default -> throw new IllegalArgumentException("SQL_TRANSFORM query has unsupported CAST type " + type);
        };
        return fields -> {
            Object input = value.evaluate(fields);
            return input == null ? null : cast.apply(input);
        };
    }

    static Expression function(String name, List<Expression> arguments) {
        int count = arguments.size();
        boolean valid = switch (name) {
            case "LOWER", "UPPER", "TRIM", "LENGTH", "ABS" -> count == 1;
            case "ROUND" -> count == 1 || count == 2;
            case "SUBSTRING", "SUBSTR" -> count == 2 || count == 3;
            case "NULLIF" -> count == 2;
            case "CONCAT" -> count > 0;
            default -> throw new IllegalArgumentException("SQL_TRANSFORM query has unsupported function " + name);
        };
        if (!valid) {
            throw new IllegalArgumentException("SQL_TRANSFORM query has invalid argument count for " + name);
        }
        return fields -> {
            Object first = arguments.get(0).evaluate(fields);
            if (first == null) {
                return null;
            }
            if (name.equals("CONCAT")) {
                StringBuilder result = new StringBuilder(first.toString());
                for (int i = 1; i < count; i++) {
                    Object next = arguments.get(i).evaluate(fields);
                    if (next == null) {
                        return null;
                    }
                    result.append(next);
                }
                return result.toString();
            }
            Object second = count > 1 ? arguments.get(1).evaluate(fields) : null;
            if (name.equals("NULLIF")) {
                return Boolean.TRUE.equals(equal(first, second)) ? null : first;
            }
            Object third = count > 2 ? arguments.get(2).evaluate(fields) : null;
            if ((count > 1 && second == null) || (count > 2 && third == null)) {
                return null;
            }
            return switch (name) {
                case "LOWER" -> first.toString().toLowerCase(Locale.ROOT);
                case "UPPER" -> first.toString().toUpperCase(Locale.ROOT);
                case "TRIM" -> first.toString().strip();
                case "LENGTH" -> (int) first.toString().codePoints().count();
                case "ABS" -> decimal(first).abs();
                case "ROUND" -> round(decimal(first), second == null ? 0 : decimal(second).intValueExact());
                case "SUBSTRING", "SUBSTR" -> substring(first.toString(), decimal(second).intValueExact(),
                        third == null ? Integer.MAX_VALUE : decimal(third).intValueExact());
                default -> throw new IllegalStateException("Unsupported SQL function " + name);
            };
        };
    }

    private static BigDecimal round(BigDecimal value, int scale) {
        if (scale < -1000 || scale > 1000) {
            throw new IllegalArgumentException("ROUND scale must be between -1000 and 1000.");
        }
        return value.setScale(scale, RoundingMode.HALF_UP);
    }

    private static String substring(String text, int start, int length) {
        if (length < 0) {
            throw new IllegalArgumentException("SUBSTRING length must be non-negative.");
        }
        int size = text.codePointCount(0, text.length());
        long offset = (long) start - 1;
        int begin = (int) Math.min(size, Math.max(0, offset));
        int end = (int) Math.min(size, Math.max(0, offset + length));
        return text.substring(text.offsetByCodePoints(0, begin), text.offsetByCodePoints(0, end));
    }
}
