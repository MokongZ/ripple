package com.ripple;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Compile once at registration. No SQL, reflection or scripting engine. */
final class MessageFilter {
    private static final Set<String> OPERATORS = Collections.unmodifiableSet(
            new HashSet<>(Arrays.asList("=", "!=", "<>", ">", ">=", "<", "<=")));

    private final Set<String> tags;
    private final Predicate<Map<String, String>> predicate;
    private final String contract;

    MessageFilter(Set<String> tags, Predicate<Map<String, String>> predicate, String contract) {
        this.tags = tags;
        this.predicate = predicate;
        this.contract = contract;
    }

    String contract() {
        return contract;
    }

    static MessageFilter compile(RippleListener listener) {
        TreeSet<String> tags = new TreeSet<>(Arrays.asList(listener.tags()));
        if (!listener.tag().isEmpty()) {
            tags.add(listener.tag());
        }
        if (tags.stream().anyMatch(tag -> tag == null || RippleStrings.isBlank(tag))) {
            throw invalid();
        }
        String expression = listener.selector().trim();
        StringBuilder signature = new StringBuilder();
        for (String tag : tags) {
            signature.append(tag.length()).append(':').append(tag);
        }
        Predicate<Map<String, String>> predicate = headers -> true;
        if (!expression.isEmpty()) {
            Parser parser = new Parser(expression);
            predicate = parser.parse();
            signature.append('|').append(String.join(" ", parser.tokens));
        }
        if (listener.strictSequence()
                || listener.idempotent()
                || listener.failurePolicy() == RippleListener.FailurePolicy.SKIP) {
            signature.append("#").append(listener.strictSequence()).append(':')
                    .append(listener.idempotent()).append(':').append(listener.idempotentKey())
                    .append(':').append(listener.failurePolicy());
        }
        return new MessageFilter(
                Collections.unmodifiableSet(new HashSet<>(tags)),
                predicate,
                signature.toString());
    }

    boolean matches(Message message) {
        Map<String, String> headers = message.headers();
        String tag = headers.get("tag");
        return (tags.isEmpty() || (tag != null && tags.contains(tag))) && predicate.test(headers);
    }

    private static RippleArgumentException invalid() {
        return new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Invalid listener filter");
    }

    private static final class Parser {
        private static final Pattern TOKEN = Pattern.compile(
                "[a-zA-Z_][a-zA-Z_0-9.-]*|'(?:''|[^'])*+'|-?[0-9]+(?:[.][0-9]+)?|>=|<=|!=|<>|[=><()]");
        private final List<String> tokens = new ArrayList<>();
        private int index;

        Parser(String expression) {
            if (expression.length() > 2048) {
                throw invalid();
            }
            Matcher matcher = TOKEN.matcher(expression);
            int position = 0;
            while (position < expression.length()) {
                if (Character.isWhitespace(expression.charAt(position))) {
                    position++;
                    continue;
                }
                if (tokens.size() >= 128
                        || !matcher.region(position, expression.length()).lookingAt()) {
                    throw invalid();
                }
                tokens.add(matcher.group());
                position = matcher.end();
            }
        }

        private boolean take(String token) {
            if (index == tokens.size() || !token.equalsIgnoreCase(tokens.get(index))) {
                return false;
            }
            index++;
            return true;
        }

        private String next() {
            if (index == tokens.size()) {
                throw invalid();
            }
            return tokens.get(index++);
        }

        Predicate<Map<String, String>> parse() {
            Predicate<Map<String, String>> result = or();
            if (index != tokens.size()) {
                throw invalid();
            }
            return result;
        }

        private Predicate<Map<String, String>> or() {
            Predicate<Map<String, String>> result = and();
            while (take("OR")) {
                result = result.or(and());
            }
            return result;
        }

        private Predicate<Map<String, String>> and() {
            Predicate<Map<String, String>> result = atom();
            while (take("AND")) {
                result = result.and(atom());
            }
            return result;
        }

        private Predicate<Map<String, String>> atom() {
            if (take("(")) {
                Predicate<Map<String, String>> nested = or();
                if (!take(")")) {
                    throw invalid();
                }
                return nested;
            }
            String key = next();
            String operator = next();
            String literal = next();
            if (!key.matches("[a-zA-Z_][a-zA-Z_0-9.-]*") || !OPERATORS.contains(operator)) {
                throw invalid();
            }
            if (literal.startsWith("'")) {
                String value = literal.substring(1, literal.length() - 1).replace("''", "'");
                return headers -> headers.containsKey(key)
                        && compare(headers.get(key).compareTo(value), operator);
            }
            if (!literal.matches("-?[0-9]+(?:[.][0-9]+)?")) {
                throw invalid();
            }
            BigDecimal value = new BigDecimal(literal);
            return headers -> {
                String raw = headers.get(key);
                if (raw == null || raw.length() > 2048) {
                    return false;
                }
                try {
                    return compare(new BigDecimal(raw).compareTo(value), operator);
                } catch (NumberFormatException ignored) {
                    return false;
                }
            };
        }

        private boolean compare(int delta, String operator) {
            switch (operator) {
                case "=":
                    return delta == 0;
                case "!=":
                case "<>":
                    return delta != 0;
                case ">":
                    return delta > 0;
                case ">=":
                    return delta >= 0;
                case "<":
                    return delta < 0;
                case "<=":
                    return delta <= 0;
                default:
                    throw invalid();
            }
        }
    }
}
