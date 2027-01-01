package com.example.magrathea.s3api.adapter.web;

import tools.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Compact recursive-descent SQL expression, predicate, alias, and aggregation engine for
 * {@link S3SelectStreamingEvaluator}.
 */
final class S3SelectSqlEngine {

    private S3SelectSqlEngine() {
    }

    record ParsedQuery(
        boolean selectStar,
        List<ProjectionItem> projections,
        Expr whereExpr,
        boolean hasAggregates,
        String jsonPathField, // null for s3object / s3object[*], or e.g. "root" for s3object[*].root
        boolean jsonWildcardRoot,
        Map<String, Expr> aliasMap,
        Set<String> referencedNamedColumns
    ) {}

    record ProjectionItem(Expr expr, String alias) {}

    // ── Values ──
    record Val(Kind kind, double numVal, boolean isInt, long intVal, String strVal, boolean boolVal) {
        enum Kind { NULL, NUMBER, STRING, BOOLEAN }

        static final Val NULL_VAL = new Val(Kind.NULL, 0, false, 0, null, false);
        static final Val TRUE_VAL = new Val(Kind.BOOLEAN, 1, true, 1, "true", true);
        static final Val FALSE_VAL = new Val(Kind.BOOLEAN, 0, true, 0, "false", false);

        static Val ofInt(long v) {
            return new Val(Kind.NUMBER, v, true, v, Long.toString(v), v != 0);
        }

        static Val ofDouble(double v) {
            return new Val(Kind.NUMBER, v, false, (long) v, formatDouble(v), v != 0.0);
        }

        static Val ofString(String s) {
            return s == null ? NULL_VAL : new Val(Kind.STRING, 0, false, 0, s, !s.isEmpty());
        }

        static Val ofBool(boolean b) {
            return b ? TRUE_VAL : FALSE_VAL;
        }

        boolean isNull() { return kind == Kind.NULL; }

        double asDouble() {
            return switch (kind) {
                case NUMBER -> numVal;
                case BOOLEAN -> boolVal ? 1.0 : 0.0;
                case STRING -> {
                    try {
                        yield Double.parseDouble(strVal.trim());
                    } catch (Exception ex) {
                        yield 0.0;
                    }
                }
                case NULL -> 0.0;
            };
        }

        long asLong() {
            return switch (kind) {
                case NUMBER -> isInt ? intVal : (long) numVal;
                case BOOLEAN -> boolVal ? 1L : 0L;
                case STRING -> {
                    try {
                        String t = strVal.trim();
                        if (t.contains(".") || t.contains("e") || t.contains("E")) {
                            yield (long) Double.parseDouble(t);
                        }
                        yield Long.parseLong(t);
                    } catch (Exception ex) {
                        yield 0L;
                    }
                }
                case NULL -> 0L;
            };
        }

        boolean isNumericOrParsable() {
            if (kind == Kind.NUMBER) return true;
            if (kind == Kind.STRING && strVal != null && !strVal.isBlank()) {
                try {
                    Double.parseDouble(strVal.trim());
                    return true;
                } catch (Exception ignored) {
                }
            }
            return false;
        }

        String asOutputString() {
            return switch (kind) {
                case NULL -> "null";
                case NUMBER -> isInt ? Long.toString(intVal) : formatDouble(numVal);
                case BOOLEAN -> boolVal ? "true" : "false";
                case STRING -> strVal;
            };
        }

        private static String formatDouble(double d) {
            if (Double.isNaN(d) || Double.isInfinite(d)) return Double.toString(d);
            BigDecimal bd = BigDecimal.valueOf(d).stripTrailingZeros();
            return bd.scale() < 0 ? bd.setScale(0).toPlainString() : bd.toPlainString();
        }
    }

    interface RowAccessor {
        Val getPositional(int zeroBased);
        Val getNamed(String name);
        Val getPath(String root, String prop);
    }

    // ── AST ──
    sealed interface Expr permits LitExpr, ColExpr, UnaryExpr, BinExpr, IsNullExpr, InExpr, LikeExpr, BetweenExpr, FuncExpr, AggExpr {}

    record LitExpr(Val val) implements Expr {}
    record ColExpr(int positionalZeroBased, String rawName, String pathProp) implements Expr {}
    record UnaryExpr(String op, Expr operand) implements Expr {}
    record BinExpr(String op, Expr left, Expr right) implements Expr {}
    record IsNullExpr(Expr operand, boolean negated) implements Expr {}
    record InExpr(Expr operand, List<Expr> items, boolean negated) implements Expr {}
    record LikeExpr(Expr operand, Expr pattern, Expr escape, boolean negated) implements Expr {}
    record BetweenExpr(Expr operand, Expr low, Expr high, boolean negated) implements Expr {}
    record FuncExpr(String name, List<Expr> args, String castType) implements Expr {}
    record AggExpr(String func, Expr arg, int slotIndex) implements Expr {}

    // ── Incremental Aggregation State ──
    static final class AggAccumulator {
        private final List<AggExpr> specs;
        private final long[] counts;
        private final double[] sums;
        private final boolean[] allInt;
        private final long[] intSums;
        private final double[] mins;
        private final double[] maxs;
        private final long[] intMins;
        private final long[] intMaxs;
        private final boolean[] hasAny;

        AggAccumulator(List<AggExpr> specs) {
            this.specs = specs;
            int n = specs.size();
            this.counts = new long[n];
            this.sums = new double[n];
            this.allInt = new boolean[n];
            this.intSums = new long[n];
            this.mins = new double[n];
            this.maxs = new double[n];
            this.intMins = new long[n];
            this.intMaxs = new long[n];
            this.hasAny = new boolean[n];
            for (int i = 0; i < n; i++) {
                allInt[i] = true;
                mins[i] = Double.POSITIVE_INFINITY;
                maxs[i] = Double.NEGATIVE_INFINITY;
                intMins[i] = Long.MAX_VALUE;
                intMaxs[i] = Long.MIN_VALUE;
            }
        }

        void accumulate(RowAccessor row, Map<String, Expr> aliasMap) {
            for (AggExpr spec : specs) {
                int i = spec.slotIndex();
                if ("count".equals(spec.func())) {
                    if (spec.arg() == null) {
                        counts[i]++;
                    } else {
                        Val v = eval(spec.arg(), row, aliasMap, null);
                        if (!v.isNull()) {
                            counts[i]++;
                        }
                    }
                } else {
                    Val v = eval(spec.arg(), row, aliasMap, null);
                    if (v.isNull()) continue;
                    counts[i]++;
                    boolean intVal = v.kind() == Val.Kind.NUMBER && v.isInt();
                    double d = v.asDouble();
                    long l = v.asLong();
                    if (!intVal) {
                        allInt[i] = false;
                    }
                    sums[i] += d;
                    if (intVal) intSums[i] += l;
                    if (!hasAny[i] || d < mins[i]) mins[i] = d;
                    if (!hasAny[i] || d > maxs[i]) maxs[i] = d;
                    if (intVal && (!hasAny[i] || l < intMins[i])) intMins[i] = l;
                    if (intVal && (!hasAny[i] || l > intMaxs[i])) intMaxs[i] = l;
                    hasAny[i] = true;
                }
            }
        }

        Val resultFor(int slotIndex) {
            AggExpr spec = specs.get(slotIndex);
            return switch (spec.func()) {
                case "count" -> Val.ofInt(counts[slotIndex]);
                case "sum" -> !hasAny[slotIndex] ? Val.ofInt(0)
                    : (allInt[slotIndex] ? Val.ofInt(intSums[slotIndex]) : Val.ofDouble(sums[slotIndex]));
                case "min" -> !hasAny[slotIndex] ? Val.NULL_VAL
                    : (allInt[slotIndex] ? Val.ofInt(intMins[slotIndex]) : Val.ofDouble(mins[slotIndex]));
                case "max" -> !hasAny[slotIndex] ? Val.NULL_VAL
                    : (allInt[slotIndex] ? Val.ofInt(intMaxs[slotIndex]) : Val.ofDouble(maxs[slotIndex]));
                case "avg" -> counts[slotIndex] == 0 ? Val.NULL_VAL : Val.ofDouble(sums[slotIndex] / counts[slotIndex]);
                default -> Val.NULL_VAL;
            };
        }
    }

    // ── Evaluation ──
    static Val eval(Expr expr, RowAccessor row, Map<String, Expr> aliasMap, AggAccumulator agg) {
        return evalWithDepth(expr, row, aliasMap, agg, 0);
    }

    private static Val evalWithDepth(Expr expr, RowAccessor row, Map<String, Expr> aliasMap, AggAccumulator agg, int depth) {
        if (depth > 32) {
            throw new IllegalArgumentException(
                "number of calls exceed maximum size, probably a cyclic reference to alias");
        }
        if (expr instanceof LitExpr lit) {
            return lit.val();
        }
        if (expr instanceof AggExpr a) {
            return agg != null ? agg.resultFor(a.slotIndex()) : Val.NULL_VAL;
        }
        if (expr instanceof ColExpr col) {
            if (col.pathProp() != null) {
                return row.getPath(col.rawName(), col.pathProp());
            }
            if (col.positionalZeroBased() >= 0) {
                return row.getPositional(col.positionalZeroBased());
            }
            if (aliasMap != null) {
                Expr aliased = aliasMap.get(col.rawName().toLowerCase(Locale.ROOT));
                if (aliased != null) {
                    return evalWithDepth(aliased, row, aliasMap, agg, depth + 1);
                }
            }
            return row.getNamed(col.rawName());
        }
        if (expr instanceof UnaryExpr u) {
            Val v = evalWithDepth(u.operand(), row, aliasMap, agg, depth + 1);
            if ("not".equals(u.op())) {
                if (v.isNull()) return Val.NULL_VAL;
                return Val.ofBool(!v.boolVal());
            }
            if ("-".equals(u.op())) {
                if (v.isNull()) return Val.NULL_VAL;
                return v.isInt() ? Val.ofInt(-v.asLong()) : Val.ofDouble(-v.asDouble());
            }
            return v;
        }
        if (expr instanceof IsNullExpr isn) {
            Val v = evalWithDepth(isn.operand(), row, aliasMap, agg, depth + 1);
            return Val.ofBool(isn.negated() ? !v.isNull() : v.isNull());
        }
        if (expr instanceof InExpr in) {
            Val v = evalWithDepth(in.operand(), row, aliasMap, agg, depth + 1);
            if (v.isNull()) return Val.NULL_VAL;
            boolean sawNull = false;
            for (Expr item : in.items()) {
                Val iv = evalWithDepth(item, row, aliasMap, agg, depth + 1);
                if (iv.isNull()) {
                    sawNull = true;
                } else if (compareVals(v, iv) == 0) {
                    return Val.ofBool(!in.negated());
                }
            }
            return sawNull ? Val.NULL_VAL : Val.ofBool(in.negated());
        }
        if (expr instanceof LikeExpr lk) {
            Val v = evalWithDepth(lk.operand(), row, aliasMap, agg, depth + 1);
            Val pat = evalWithDepth(lk.pattern(), row, aliasMap, agg, depth + 1);
            if (v.isNull() || pat.isNull()) return Val.NULL_VAL;
            Character esc = null;
            if (lk.escape() != null) {
                Val ev = evalWithDepth(lk.escape(), row, aliasMap, agg, depth + 1);
                if (!ev.isNull() && !ev.asOutputString().isEmpty()) {
                    esc = ev.asOutputString().charAt(0);
                }
            }
            boolean matched = matchLike(v.asOutputString(), pat.asOutputString(), esc);
            return Val.ofBool(lk.negated() ? !matched : matched);
        }
        if (expr instanceof BetweenExpr bw) {
            Val v = evalWithDepth(bw.operand(), row, aliasMap, agg, depth + 1);
            Val lo = evalWithDepth(bw.low(), row, aliasMap, agg, depth + 1);
            Val hi = evalWithDepth(bw.high(), row, aliasMap, agg, depth + 1);
            if (v.isNull() || lo.isNull() || hi.isNull()) return Val.NULL_VAL;
            boolean inside = compareVals(v, lo) >= 0 && compareVals(v, hi) <= 0;
            return Val.ofBool(bw.negated() ? !inside : inside);
        }
        if (expr instanceof FuncExpr fn) {
            return evalFunc(fn, row, aliasMap, agg, depth + 1);
        }
        if (expr instanceof BinExpr b) {
            String op = b.op();
            if ("and".equals(op)) {
                Val l = evalWithDepth(b.left(), row, aliasMap, agg, depth + 1);
                if (!l.isNull() && !l.boolVal()) return Val.FALSE_VAL;
                Val r = evalWithDepth(b.right(), row, aliasMap, agg, depth + 1);
                if (l.isNull() || r.isNull()) return Val.NULL_VAL;
                return Val.ofBool(l.boolVal() && r.boolVal());
            }
            if ("or".equals(op)) {
                Val l = evalWithDepth(b.left(), row, aliasMap, agg, depth + 1);
                if (!l.isNull() && l.boolVal()) return Val.TRUE_VAL;
                Val r = evalWithDepth(b.right(), row, aliasMap, agg, depth + 1);
                if (l.isNull() || r.isNull()) return Val.NULL_VAL;
                return Val.ofBool(l.boolVal() || r.boolVal());
            }
            Val l = evalWithDepth(b.left(), row, aliasMap, agg, depth + 1);
            Val r = evalWithDepth(b.right(), row, aliasMap, agg, depth + 1);
            if (l.isNull() || r.isNull()) return Val.NULL_VAL;
            return switch (op) {
                case "+" -> (l.isInt() && r.isInt()) ? Val.ofInt(l.asLong() + r.asLong()) : Val.ofDouble(l.asDouble() + r.asDouble());
                case "-" -> (l.isInt() && r.isInt()) ? Val.ofInt(l.asLong() - r.asLong()) : Val.ofDouble(l.asDouble() - r.asDouble());
                case "*" -> (l.isInt() && r.isInt()) ? Val.ofInt(l.asLong() * r.asLong()) : Val.ofDouble(l.asDouble() * r.asDouble());
                case "/" -> {
                    double rv = r.asDouble();
                    yield rv == 0.0 ? Val.NULL_VAL : Val.ofDouble(l.asDouble() / rv);
                }
                case "=" -> Val.ofBool(compareVals(l, r) == 0);
                case "!=", "<>" -> Val.ofBool(compareVals(l, r) != 0);
                case "<" -> Val.ofBool(compareVals(l, r) < 0);
                case "<=" -> Val.ofBool(compareVals(l, r) <= 0);
                case ">" -> Val.ofBool(compareVals(l, r) > 0);
                case ">=" -> Val.ofBool(compareVals(l, r) >= 0);
                default -> Val.NULL_VAL;
            };
        }
        return Val.NULL_VAL;
    }

    private static Val evalFunc(FuncExpr fn, RowAccessor row, Map<String, Expr> aliasMap, AggAccumulator agg, int depth) {
        String name = fn.name();
        if ("coalesce".equals(name)) {
            for (Expr arg : fn.args()) {
                Val candidate = evalWithDepth(arg, row, aliasMap, agg, depth);
                if (!candidate.isNull()) {
                    return candidate;
                }
            }
            return Val.NULL_VAL;
        }
        if ("nullif".equals(name) && fn.args().size() == 2) {
            Val a = evalWithDepth(fn.args().get(0), row, aliasMap, agg, depth);
            Val b = evalWithDepth(fn.args().get(1), row, aliasMap, agg, depth);
            if (a.isNull()) return Val.NULL_VAL;
            if (!b.isNull() && compareVals(a, b) == 0) return Val.NULL_VAL;
            return a;
        }
        if (fn.args().isEmpty()) return Val.NULL_VAL;
        Val v = evalWithDepth(fn.args().get(0), row, aliasMap, agg, depth);
        if (v.isNull()) return Val.NULL_VAL;
        return switch (name) {
            case "int" -> Val.ofInt(v.asLong());
            case "float" -> Val.ofDouble(v.asDouble());
            case "lower" -> Val.ofString(v.asOutputString().toLowerCase(Locale.ROOT));
            case "upper" -> Val.ofString(v.asOutputString().toUpperCase(Locale.ROOT));
            case "char_length", "character_length" -> Val.ofInt(v.asOutputString().length());
            case "substring" -> {
                String s = v.asOutputString();
                if (fn.args().size() < 2) yield Val.ofString(s);
                Val startVal = evalWithDepth(fn.args().get(1), row, aliasMap, agg, depth);
                if (startVal.isNull()) yield Val.NULL_VAL;
                int start = (int) startVal.asLong();
                int from = Math.max(0, start - 1);
                if (from >= s.length()) yield Val.ofString("");
                if (fn.args().size() >= 3) {
                    Val lenVal = evalWithDepth(fn.args().get(2), row, aliasMap, agg, depth);
                    if (lenVal.isNull()) yield Val.NULL_VAL;
                    int len = (int) lenVal.asLong();
                    if (len <= 0) yield Val.ofString("");
                    int to = Math.min(s.length(), from + len);
                    yield Val.ofString(s.substring(from, to));
                }
                yield Val.ofString(s.substring(from));
            }
            case "cast" -> {
                String t = fn.castType() == null ? "" : fn.castType().toLowerCase(Locale.ROOT);
                if (t.startsWith("int") || "bigint".equals(t)) yield Val.ofInt(v.asLong());
                if (t.startsWith("float") || t.startsWith("double") || t.startsWith("dec") || t.startsWith("num"))
                    yield Val.ofDouble(v.asDouble());
                yield Val.ofString(v.asOutputString());
            }
            default -> v;
        };
    }

    private static boolean matchLike(String text, String pattern, Character escapeChar) {
        StringBuilder regex = new StringBuilder("^");
        int n = pattern.length();
        for (int i = 0; i < n; i++) {
            char c = pattern.charAt(i);
            if (escapeChar != null && c == escapeChar && i + 1 < n) {
                regex.append(Pattern.quote(String.valueOf(pattern.charAt(++i))));
            } else if (c == '%') {
                regex.append(".*");
            } else if (c == '_') {
                regex.append('.');
            } else if (c == '[') {
                int close = pattern.indexOf(']', i + 1);
                if (close > i + 1) {
                    regex.append(pattern, i, close + 1);
                    i = close;
                } else {
                    regex.append("\\[");
                }
            } else if ("\\^$.|+(){}".indexOf(c) >= 0) {
                regex.append('\\').append(c);
            } else {
                regex.append(c);
            }
        }
        regex.append('$');
        return Pattern.compile(regex.toString(), Pattern.DOTALL).matcher(text).matches();
    }

    private static int compareVals(Val a, Val b) {
        if (a.kind() == Val.Kind.NUMBER || b.kind() == Val.Kind.NUMBER) {
            if (a.isNumericOrParsable() && b.isNumericOrParsable()) {
                return Double.compare(a.asDouble(), b.asDouble());
            }
        }
        if (a.kind() == Val.Kind.BOOLEAN && b.kind() == Val.Kind.BOOLEAN) {
            return Boolean.compare(a.boolVal(), b.boolVal());
        }
        return a.asOutputString().compareTo(b.asOutputString());
    }

    // ── Parser ──
    static ParsedQuery parse(String rawSql, List<AggExpr> aggCollector) {
        String sql = rawSql.trim();
        while (sql.endsWith(";")) {
            sql = sql.substring(0, sql.length() - 1).trim();
        }
        List<Token> tokens = tokenize(sql);
        Parser p = new Parser(tokens, aggCollector);
        return p.parseQuery();
    }

    private enum TokType { IDENT, NUMBER, STRING, DQUOTE, OP, LPAREN, RPAREN, COMMA, DOT, STAR, LBRACKET, RBRACKET, EOF }
    private record Token(TokType type, String text) {}

    private static List<Token> tokenize(String s) {
        List<Token> out = new ArrayList<>();
        int i = 0, n = s.length();
        while (i < n) {
            char c = s.charAt(i);
            if (Character.isWhitespace(c)) { i++; continue; }
            if (c == '(') { out.add(new Token(TokType.LPAREN, "(")); i++; continue; }
            if (c == ')') { out.add(new Token(TokType.RPAREN, ")")); i++; continue; }
            if (c == '[') { out.add(new Token(TokType.LBRACKET, "[")); i++; continue; }
            if (c == ']') { out.add(new Token(TokType.RBRACKET, "]")); i++; continue; }
            if (c == ',') { out.add(new Token(TokType.COMMA, ",")); i++; continue; }
            if (c == '.') { out.add(new Token(TokType.DOT, ".")); i++; continue; }
            if (c == '*') { out.add(new Token(TokType.STAR, "*")); i++; continue; }
            if (c == '+' || c == '-' || c == '/') { out.add(new Token(TokType.OP, String.valueOf(c))); i++; continue; }
            if (c == '=' || c == '!' || c == '<' || c == '>') {
                if (i + 1 < n) {
                    String two = s.substring(i, i + 2);
                    if ("!=".equals(two) || "<>".equals(two) || "<=".equals(two) || ">=".equals(two)) {
                        out.add(new Token(TokType.OP, two));
                        i += 2;
                        continue;
                    }
                }
                out.add(new Token(TokType.OP, String.valueOf(c)));
                i++;
                continue;
            }
            if (c == '\'' || c == '"') {
                char quote = c;
                i++;
                StringBuilder sb = new StringBuilder();
                while (i < n) {
                    char ch = s.charAt(i);
                    if (ch == '\\' && i + 1 < n) {
                        sb.append(s.charAt(i + 1));
                        i += 2;
                    } else if (ch == quote) {
                        if (i + 1 < n && s.charAt(i + 1) == quote) {
                            sb.append(quote);
                            i += 2;
                        } else {
                            i++;
                            break;
                        }
                    } else {
                        sb.append(ch);
                        i++;
                    }
                }
                out.add(new Token(quote == '\'' ? TokType.STRING : TokType.DQUOTE, sb.toString()));
                continue;
            }
            if (Character.isDigit(c)) {
                int start = i;
                while (i < n && (Character.isDigit(s.charAt(i)) || s.charAt(i) == '.')) i++;
                out.add(new Token(TokType.NUMBER, s.substring(start, i)));
                continue;
            }
            if (Character.isLetter(c) || c == '_') {
                int start = i;
                while (i < n && (Character.isLetterOrDigit(s.charAt(i)) || s.charAt(i) == '_')) i++;
                out.add(new Token(TokType.IDENT, s.substring(start, i)));
                continue;
            }
            throw new IllegalArgumentException("Unexpected character in S3 Select SQL: " + c);
        }
        out.add(new Token(TokType.EOF, ""));
        return out;
    }

    private static final class Parser {
        private final List<Token> tokens;
        private final List<AggExpr> aggCollector;
        private final Set<String> referencedNamedCols = new LinkedHashSet<>();
        private int pos = 0;

        Parser(List<Token> tokens, List<AggExpr> aggCollector) {
            this.tokens = tokens;
            this.aggCollector = aggCollector;
        }

        private Token peek() { return tokens.get(pos); }
        private Token next() { return tokens.get(pos++); }
        private boolean matchIdent(String kw) {
            if (peek().type() == TokType.IDENT && peek().text().equalsIgnoreCase(kw)) {
                pos++;
                return true;
            }
            return false;
        }

        ParsedQuery parseQuery() {
            if (!matchIdent("SELECT")) {
                throw new IllegalArgumentException("Invalid S3 Select SQL expression: expected SELECT");
            }
            boolean selectStar = false;
            List<ProjectionItem> projections = new ArrayList<>();
            Map<String, Expr> aliasMap = new LinkedHashMap<>();

            if (peek().type() == TokType.STAR && tokens.get(pos + 1).type() == TokType.IDENT
                    && "FROM".equalsIgnoreCase(tokens.get(pos + 1).text())) {
                next();
                selectStar = true;
            } else {
                while (true) {
                    Expr expr = parseOr();
                    String alias = null;
                    if (matchIdent("AS")) {
                        Token aTok = next();
                        if (aTok.type() != TokType.IDENT && aTok.type() != TokType.DQUOTE) {
                            throw new IllegalArgumentException("Expected alias name after AS");
                        }
                        alias = aTok.text();
                        aliasMap.put(alias.toLowerCase(Locale.ROOT), expr);
                    }
                    projections.add(new ProjectionItem(expr, alias));
                    if (peek().type() == TokType.COMMA) {
                        next();
                    } else {
                        break;
                    }
                }
            }

            if (!matchIdent("FROM")) {
                throw new IllegalArgumentException("Invalid S3 Select SQL expression: expected FROM");
            }
            if (!matchIdent("S3Object") && !matchIdent("stdin")) {
                throw new IllegalArgumentException("Invalid S3 Select SQL expression: expected FROM S3Object");
            }
            boolean jsonWildcardRoot = false;
            String jsonPathField = null;
            if (peek().type() == TokType.LBRACKET) {
                next();
                if (peek().type() == TokType.STAR) next();
                if (peek().type() != TokType.RBRACKET) {
                    throw new IllegalArgumentException("Expected ']' in S3Object[*]");
                }
                next();
                jsonWildcardRoot = true;
                if (peek().type() == TokType.DOT) {
                    next();
                    Token fld = next();
                    jsonPathField = fld.text();
                }
            }
            // Optional table alias (e.g., FROM S3Object s)
            if (peek().type() == TokType.IDENT
                    && !"WHERE".equalsIgnoreCase(peek().text())
                    && !"LIMIT".equalsIgnoreCase(peek().text())) {
                next();
            }

            Expr whereExpr = null;
            if (matchIdent("WHERE")) {
                whereExpr = parseOr();
            }
            if (matchIdent("LIMIT")) {
                if (peek().type() == TokType.NUMBER) next();
            }
            if (peek().type() != TokType.EOF) {
                throw new IllegalArgumentException(
                    "UnsupportedSyntax: unexpected token '" + peek().text() + "' in S3 Select SQL");
            }

            detectCyclicAliases(aliasMap);
            return new ParsedQuery(
                selectStar,
                List.copyOf(projections),
                whereExpr,
                !aggCollector.isEmpty(),
                jsonPathField,
                jsonWildcardRoot,
                aliasMap,
                Set.copyOf(referencedNamedCols));
        }

        private void detectCyclicAliases(Map<String, Expr> aliasMap) {
            for (String alias : aliasMap.keySet()) {
                Set<String> visiting = new LinkedHashSet<>();
                checkAliasCycle(alias, aliasMap, visiting);
            }
        }

        private void checkAliasCycle(String alias, Map<String, Expr> aliasMap, Set<String> visiting) {
            if (!visiting.add(alias)) {
                throw new IllegalArgumentException(
                    "number of calls exceed maximum size, probably a cyclic reference to alias");
            }
            Expr body = aliasMap.get(alias);
            if (body != null) {
                for (String dep : collectNamedRefs(body)) {
                    if (aliasMap.containsKey(dep)) {
                        checkAliasCycle(dep, aliasMap, visiting);
                    }
                }
            }
            visiting.remove(alias);
        }

        private Set<String> collectNamedRefs(Expr e) {
            Set<String> out = new LinkedHashSet<>();
            collectNamedRefsRec(e, out);
            return out;
        }

        private void collectNamedRefsRec(Expr e, Set<String> out) {
            if (e instanceof ColExpr c && c.positionalZeroBased() < 0 && c.pathProp() == null) {
                out.add(c.rawName().toLowerCase(Locale.ROOT));
            } else if (e instanceof UnaryExpr u) {
                collectNamedRefsRec(u.operand(), out);
            } else if (e instanceof IsNullExpr isn) {
                collectNamedRefsRec(isn.operand(), out);
            } else if (e instanceof InExpr in) {
                collectNamedRefsRec(in.operand(), out);
                for (Expr item : in.items()) collectNamedRefsRec(item, out);
            } else if (e instanceof LikeExpr lk) {
                collectNamedRefsRec(lk.operand(), out);
                collectNamedRefsRec(lk.pattern(), out);
                if (lk.escape() != null) collectNamedRefsRec(lk.escape(), out);
            } else if (e instanceof BetweenExpr bw) {
                collectNamedRefsRec(bw.operand(), out);
                collectNamedRefsRec(bw.low(), out);
                collectNamedRefsRec(bw.high(), out);
            } else if (e instanceof BinExpr b) {
                collectNamedRefsRec(b.left(), out);
                collectNamedRefsRec(b.right(), out);
            } else if (e instanceof FuncExpr f) {
                for (Expr a : f.args()) collectNamedRefsRec(a, out);
            } else if (e instanceof AggExpr a && a.arg() != null) {
                collectNamedRefsRec(a.arg(), out);
            }
        }

        private Expr parseOr() {
            Expr left = parseAnd();
            while (matchIdent("OR")) {
                left = new BinExpr("or", left, parseAnd());
            }
            return left;
        }

        private Expr parseAnd() {
            Expr left = parseNot();
            while (matchIdent("AND")) {
                left = new BinExpr("and", left, parseNot());
            }
            return left;
        }

        private Expr parseNot() {
            if (matchIdent("NOT")) {
                return new UnaryExpr("not", parseNot());
            }
            return parseComparison();
        }

        private Expr parseComparison() {
            Expr left = parseAdditive();
            if (matchIdent("IS")) {
                boolean neg = matchIdent("NOT");
                if (!matchIdent("NULL")) {
                    throw new IllegalArgumentException("Expected NULL after IS [NOT]");
                }
                return new IsNullExpr(left, neg);
            }
            boolean negated = false;
            if (peek().type() == TokType.IDENT && "NOT".equalsIgnoreCase(peek().text())
                    && pos + 1 < tokens.size() && tokens.get(pos + 1).type() == TokType.IDENT
                    && ("IN".equalsIgnoreCase(tokens.get(pos + 1).text())
                        || "LIKE".equalsIgnoreCase(tokens.get(pos + 1).text())
                        || "BETWEEN".equalsIgnoreCase(tokens.get(pos + 1).text()))) {
                next();
                negated = true;
            }
            if (matchIdent("IN")) {
                if (peek().type() != TokType.LPAREN) {
                    throw new IllegalArgumentException("UnsupportedSyntax: expected '(' after IN");
                }
                next();
                List<Expr> items = new ArrayList<>();
                if (peek().type() != TokType.RPAREN) {
                    while (true) {
                        items.add(parseOr());
                        if (peek().type() == TokType.COMMA) next();
                        else break;
                    }
                }
                expectRparen();
                return new InExpr(left, List.copyOf(items), negated);
            }
            if (matchIdent("LIKE")) {
                Expr pattern = parseAdditive();
                Expr escape = null;
                if (matchIdent("ESCAPE")) {
                    escape = parseAdditive();
                }
                return new LikeExpr(left, pattern, escape, negated);
            }
            if (matchIdent("BETWEEN")) {
                Expr low = parseAdditive();
                if (!matchIdent("AND")) {
                    throw new IllegalArgumentException("UnsupportedSyntax: expected AND in BETWEEN expression");
                }
                Expr high = parseAdditive();
                return new BetweenExpr(left, low, high, negated);
            }
            if (peek().type() == TokType.OP) {
                String op = peek().text();
                if ("=".equals(op) || "!=".equals(op) || "<>".equals(op)
                        || "<".equals(op) || "<=".equals(op) || ">".equals(op) || ">=".equals(op)) {
                    next();
                    Expr right = parseAdditive();
                    return new BinExpr(op, left, right);
                }
            }
            return left;
        }

        private Expr parseAdditive() {
            Expr left = parseMultiplicative();
            while (peek().type() == TokType.OP && ("+".equals(peek().text()) || "-".equals(peek().text()))) {
                String op = next().text();
                left = new BinExpr(op, left, parseMultiplicative());
            }
            return left;
        }

        private Expr parseMultiplicative() {
            Expr left = parseUnary();
            while ((peek().type() == TokType.STAR) || (peek().type() == TokType.OP && "/".equals(peek().text()))) {
                String op = next().text();
                left = new BinExpr(op, left, parseUnary());
            }
            return left;
        }

        private Expr parseUnary() {
            if (peek().type() == TokType.OP && ("-".equals(peek().text()) || "+".equals(peek().text()))) {
                String op = next().text();
                return new UnaryExpr(op, parseUnary());
            }
            return parsePrimary();
        }

        private Expr parsePrimary() {
            Token t = peek();
            if (t.type() == TokType.LPAREN) {
                next();
                Expr inner = parseOr();
                if (peek().type() != TokType.RPAREN) {
                    throw new IllegalArgumentException("Missing closing ')' in S3 Select SQL");
                }
                next();
                return inner;
            }
            if (t.type() == TokType.NUMBER) {
                next();
                if (t.text().contains(".")) {
                    return new LitExpr(Val.ofDouble(Double.parseDouble(t.text())));
                }
                return new LitExpr(Val.ofInt(Long.parseLong(t.text())));
            }
            if (t.type() == TokType.STRING || t.type() == TokType.DQUOTE) {
                next();
                return new LitExpr(Val.ofString(t.text()));
            }
            if (t.type() == TokType.IDENT) {
                next();
                String lower = t.text().toLowerCase(Locale.ROOT);
                if ("true".equals(lower)) return new LitExpr(Val.TRUE_VAL);
                if ("false".equals(lower)) return new LitExpr(Val.FALSE_VAL);
                if ("null".equals(lower)) return new LitExpr(Val.NULL_VAL);

                // Function or aggregate call
                if (peek().type() == TokType.LPAREN) {
                    next();
                    if ("count".equals(lower) || "sum".equals(lower) || "min".equals(lower)
                            || "max".equals(lower) || "avg".equals(lower)) {
                        Expr arg = null;
                        if (peek().type() == TokType.STAR) {
                            next();
                        } else if (peek().type() != TokType.RPAREN) {
                            arg = parseOr();
                        }
                        expectRparen();
                        AggExpr agg = new AggExpr(lower, arg, aggCollector.size());
                        aggCollector.add(agg);
                        return agg;
                    }
                    if ("cast".equals(lower)) {
                        Expr arg = parseOr();
                        if (!matchIdent("AS")) {
                            throw new IllegalArgumentException("Expected AS in CAST(...)");
                        }
                        Token typeTok = next();
                        expectRparen();
                        return new FuncExpr("cast", List.of(arg), typeTok.text());
                    }
                    List<Expr> args = new ArrayList<>();
                    if (peek().type() != TokType.RPAREN) {
                        while (true) {
                            args.add(parseOr());
                            if (peek().type() == TokType.COMMA) next();
                            else break;
                        }
                    }
                    expectRparen();
                    return new FuncExpr(lower, args, null);
                }

                // Qualified path ref (e.g., _1.c1 or s._1 or s.c1)
                if (peek().type() == TokType.DOT) {
                    next();
                    Token prop = next();
                    if (t.text().startsWith("_")) {
                        return new ColExpr(-1, t.text(), prop.text());
                    }
                    // Table alias prefix like s._1 or s.name
                    return buildColExpr(prop.text());
                }
                return buildColExpr(t.text());
            }
            throw new IllegalArgumentException("Unexpected token in S3 Select SQL: " + t.text());
        }

        private ColExpr buildColExpr(String name) {
            if (name.startsWith("_") && name.length() > 1) {
                try {
                    int oneBased = Integer.parseInt(name.substring(1));
                    if (oneBased >= 1) {
                        return new ColExpr(oneBased - 1, name, null);
                    }
                } catch (NumberFormatException ignored) {
                }
            }
            referencedNamedCols.add(name);
            return new ColExpr(-1, name, null);
        }

        private void expectRparen() {
            if (peek().type() != TokType.RPAREN) {
                throw new IllegalArgumentException("Expected ')' in S3 Select SQL");
            }
            next();
        }
    }
}
