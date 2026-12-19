package com.ebremer.beakgraph.rdfarray;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import org.apache.jena.query.QueryParseException;

/**
 * Makes a SPARQL-array query into one stock Jena's ARQ parser reads
 * (STOCKJENA.md §2.3), as BeakGraph-rs's {@code sparql/array.rs} does for its
 * own engine:
 *
 * <ul>
 *   <li>a collection in a pattern, {@code ?s :p ( 1 ?x ... ( undef ?y ) )},
 *       becomes a blank node in its place and a triple that spells its
 *       elements to the property function {@link SeqVocab#MATCH};</li>
 *   <li>{@code UNNEST(e AS ?x AT ?i)} becomes {@code BIND(e AS ?_bg_u1)
 *       LATERAL { ?_bg_u1 bg:members ( ?x ?i ) }};</li>
 *   <li>{@code SEQ}, {@code SEQLEN}, {@code isSEQ}, indexes, slices and
 *       {@code IN ?seq} become calls of BeakGraph's functions;</li>
 *   <li>a sequence in a CONSTRUCT template becomes a variable that the
 *       {@code WHERE} clause binds.</li>
 * </ul>
 *
 * <p>Everything else is copied as it is written, white space and comments
 * included, so a query without SPARQL-array comes back unchanged
 * ({@link #rewrite} gives null) and line numbers in Jena's messages hold. The
 * output is itself a query this class leaves alone: the arguments of a
 * registered property function are a list of arguments, not a sequence.
 *
 * <p>This reads the query's structure (which parenthesis is a collection,
 * which a path, an expression, a list of arguments), not its meaning. What it
 * does not understand it says so ({@link NotUnderstood}), for the caller to
 * give to Jena's own parser.
 */
final class SparqlArrayRewriter {

    /** The query is not one this class can read: wrong, or a form of ARQ's it does not know. */
    static final class NotUnderstood extends RuntimeException {
        NotUnderstood() {
            super(null, null, false, false);
        }
    }

    /** The prefix of the variables a rewrite adds. No result shows them ({@link ParserSparqlArray}). */
    static final String INTERNAL = "_bg_";

    private static final String NODE = "bgn";

    private enum Kind { IRI, PNAME, VAR, STR, NUM, LANG, BNODE, WORD, PUNCT, GAP, NAMED_GAP }

    private record Tok(Kind kind, String text, int from, int to) {}

    private final String src;
    private final List<Tok> toks;
    private final Predicate<String> propertyFunction;
    private int pos;
    private boolean changed;
    private int next = 1;
    private final Map<String, String> prefixes = new HashMap<>();
    /** Triples the statement being read needs after it: its sequences' elements, its inner blank nodes' properties. */
    private List<String> after = new ArrayList<>();
    /** BINDs a template needs in the WHERE clause. */
    private final List<String> binds = new ArrayList<>();
    /** The template's blank node labels that occur in its sequences, and the variable each becomes. */
    private final Map<String, String> templateNodes = new LinkedHashMap<>();

    private SparqlArrayRewriter(String src, Predicate<String> propertyFunction) {
        this.src = src;
        this.toks = lex(src);
        this.propertyFunction = propertyFunction;
        for (Tok t : toks) {        // a query this class wrote, printed and read again, keeps its names
            String name = t.kind == Kind.VAR ? t.text.substring(1) : t.kind == Kind.BNODE ? t.text.substring(2) : "";
            if (name.startsWith(INTERNAL) || name.startsWith(NODE)) {
                String digits = name.replaceAll("^\\D*", "");
                if (!digits.isEmpty() && digits.length() < 9 && digits.chars().allMatch(c -> c >= '0' && c <= '9')) {
                    next = Math.max(next, Integer.parseInt(digits) + 1);
                }
            }
        }
    }

    /**
     * {@code query} without SPARQL-array, or null when it has none.
     *
     * @param propertyFunction whether an IRI names a property function, whose collections are lists of arguments
     * @throws QueryParseException for a SPARQL-array construct written wrong
     * @throws NotUnderstood when the query is not one this class can read
     */
    static String rewrite(String query, Predicate<String> propertyFunction) {
        SparqlArrayRewriter r = new SparqlArrayRewriter(query, propertyFunction);
        String out = r.query();
        return r.changed ? out : null;
    }

    // ---------------------------------------------------------------- tokens

    private static boolean nameStart(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c >= 0xC0;
    }

    private static boolean nameChar(char c) {
        return nameStart(c) || digit(c) || c == '-' || c == '\u00B7';
    }

    private static boolean digit(char c) {
        return c >= '0' && c <= '9';
    }

    private static List<Tok> lex(String s) {
        List<Tok> out = new ArrayList<>();
        int n = s.length();
        int i = 0;
        while (i < n) {
            char c = s.charAt(i);
            if (c <= ' ' || c == '\uFEFF') {
                i++;
                continue;
            }
            if (c == '#') {
                while (i < n && s.charAt(i) != '\n' && s.charAt(i) != '\r') {
                    i++;
                }
                continue;
            }
            int j = i;
            Kind kind;
            if (c == '<') {
                int k = i + 1;
                while (k < n && s.charAt(k) > ' ' && "<>{}^`|".indexOf(s.charAt(k)) < 0) {
                    k++;
                }
                if (k < n && s.charAt(k) == '>') {
                    kind = Kind.IRI;
                    j = k + 1;
                } else {
                    kind = Kind.PUNCT;
                    j = i + (s.startsWith("<<(", i) ? 3 : s.startsWith("<<", i) || s.startsWith("<=", i) ? 2 : 1);
                }
            } else if (c == '"' || c == '\'') {
                kind = Kind.STR;
                String q = String.valueOf(c);
                boolean isLong = s.startsWith(q.repeat(3), i);
                j = i + (isLong ? 3 : 1);
                for (;;) {
                    if (j >= n) {
                        throw new NotUnderstood();
                    }
                    char d = s.charAt(j);
                    if (d == '\\') {
                        j += 2;
                    } else if (isLong ? s.startsWith(q.repeat(3), j) : d == c) {
                        j += isLong ? 3 : 1;
                        break;
                    } else if (!isLong && (d == '\n' || d == '\r')) {
                        throw new NotUnderstood();
                    } else {
                        j++;
                    }
                }
            } else if (s.startsWith("...", i)) {
                j = i + 3;
                kind = Kind.GAP;
                if (j + 1 < n && (s.charAt(j) == '?' || s.charAt(j) == '$') && varChar(s.charAt(j + 1))) {
                    kind = Kind.NAMED_GAP;
                    j = varEnd(s, j + 1);
                }
            } else if (digit(c) || (c == '.' && i + 1 < n && digit(s.charAt(i + 1)))) {
                kind = Kind.NUM;
                j = numberEnd(s, i);
            } else if ((c == '?' || c == '$') && i + 1 < n && varChar(s.charAt(i + 1))) {
                kind = Kind.VAR;
                j = varEnd(s, i + 1);
            } else if (c == '@') {
                kind = Kind.LANG;
                j = i + 1;
                while (j < n && (nameChar(s.charAt(j)) && s.charAt(j) < 0x80 && s.charAt(j) != '_')) {
                    j++;
                }
                if (j == i + 1) {
                    throw new NotUnderstood();
                }
            } else if (c == '_' && i + 1 < n && s.charAt(i + 1) == ':') {
                kind = Kind.BNODE;
                j = trimDots(s, i + 2, nameEnd(s, i + 2, false));
            } else if (s.startsWith(":=", i)) {
                kind = Kind.PUNCT;
                j = i + 2;
            } else if (nameStart(c) || c == ':') {
                j = trimDots(s, i, nameEnd(s, i, false));
                if (j < n && s.charAt(j) == ':') {
                    kind = Kind.PNAME;
                    j = trimDots(s, j + 1, nameEnd(s, j + 1, true));
                } else {
                    kind = Kind.WORD;
                }
            } else {
                kind = Kind.PUNCT;
                int len = 1;
                for (String p : new String[] {")>>", ">>", ">=", "{|", "|}", "||", "&&", "!=", "^^"}) {
                    if (s.startsWith(p, i)) {
                        len = p.length();
                        break;
                    }
                }
                if (len == 1 && "{}()[],;.|/^*+!=~-?>&".indexOf(c) < 0) {
                    throw new NotUnderstood();
                }
                j = i + len;
            }
            out.add(new Tok(kind, s.substring(i, Math.min(j, n)), i, Math.min(j, n)));
            i = j;
        }
        return out;
    }

    private static boolean varChar(char c) {
        return (nameChar(c) && c != '-');
    }

    private static int varEnd(String s, int j) {
        while (j < s.length() && varChar(s.charAt(j))) {
            j++;
        }
        return j;
    }

    private static int numberEnd(String s, int j) {
        int n = s.length();
        while (j < n && digit(s.charAt(j))) {
            j++;
        }
        if (j + 1 < n && s.charAt(j) == '.' && digit(s.charAt(j + 1))) {
            j++;
            while (j < n && digit(s.charAt(j))) {
                j++;
            }
        }
        if (j < n && (s.charAt(j) == 'e' || s.charAt(j) == 'E')) {
            int k = j + 1;
            if (k < n && (s.charAt(k) == '+' || s.charAt(k) == '-')) {
                k++;
            }
            if (k < n && digit(s.charAt(k))) {
                while (k < n && digit(s.charAt(k))) {
                    k++;
                }
                j = k;
            }
        }
        return j;
    }

    /** The end of a name from {@code j}; a prefixed name's local part ({@code local}) also holds colons and escapes. */
    private static int nameEnd(String s, int j, boolean local) {
        int n = s.length();
        while (j < n) {
            char c = s.charAt(j);
            if (nameChar(c) || c == '.' || (local && c == ':')) {
                j++;
            } else if (local && c == '%' && j + 2 < n) {
                j += 3;
            } else if (local && c == '\\' && j + 1 < n) {
                j += 2;
            } else {
                break;
            }
        }
        return j;
    }

    /** A name does not end in a dot: {@code :a...} is {@code :a} and a gap. */
    private static int trimDots(String s, int from, int to) {
        while (to > from && s.charAt(to - 1) == '.' && !(to - 2 >= from && s.charAt(to - 2) == '\\')) {
            to--;
        }
        return to;
    }

    // ---------------------------------------------------------------- reading

    private Tok peek() {
        return peek(0);
    }

    private Tok peek(int k) {
        return pos + k < toks.size() ? toks.get(pos + k) : null;
    }

    private boolean at(Kind kind) {
        return peek() != null && peek().kind == kind;
    }

    private boolean punct(String p) {
        return punct(0, p);
    }

    private boolean punct(int k, String p) {
        Tok t = peek(k);
        return t != null && t.kind == Kind.PUNCT && t.text.equals(p);
    }

    private boolean word(String w) {
        return word(0, w);
    }

    private boolean word(int k, String w) {
        Tok t = peek(k);
        return t != null && t.kind == Kind.WORD && t.text.equalsIgnoreCase(w);
    }

    /** The white space and comments before the next token. */
    private String lead() {
        if (peek() == null) {
            throw new NotUnderstood();
        }
        return src.substring(pos == 0 ? 0 : toks.get(pos - 1).to, peek().from);
    }

    /** The next token, with what stands before it: concatenated, these are the query as written. */
    private String take() {
        String text = lead() + peek().text;
        pos++;
        return text;
    }

    private String take(String p) {
        if (!punct(p)) {
            throw new NotUnderstood();
        }
        return take();
    }

    private String takeWord(String w) {
        if (!word(w)) {
            throw new NotUnderstood();
        }
        return take();
    }

    private String take(Kind kind) {
        if (!at(kind)) {
            throw new NotUnderstood();
        }
        return take();
    }

    /** Tokens {@code from..to} without their comments. */
    private String plain(int from, int to) {
        StringBuilder sb = new StringBuilder();
        for (int i = from; i < to; i++) {
            if (i > from && toks.get(i).from > toks.get(i - 1).to) {
                sb.append(' ');
            }
            sb.append(toks.get(i).text);
        }
        return sb.toString();
    }

    private QueryParseException wrong(String why) {
        int offset = peek() == null ? src.length() : peek().from;
        int line = 1;
        int col = 1;
        for (int i = 0; i < offset; i++) {
            if (src.charAt(i) == '\n') {
                line++;
                col = 1;
            } else {
                col++;
            }
        }
        return new QueryParseException("SPARQL-array: " + why + ", at line " + line + ", column " + col, line, col);
    }

    private static String call(String function, String... args) {
        return "<" + function + ">(" + String.join(" , ", args) + ")";
    }

    private static String iri(String iri) {
        return "<" + iri + ">";
    }

    // ---------------------------------------------------------------- the query

    private String query() {
        StringBuilder out = new StringBuilder();
        for (;;) {
            if (word("BASE") || word("VERSION")) {
                out.append(take()).append(take());
            } else if (word("PREFIX")) {
                out.append(take());
                String name = peek() == null ? "" : peek().text;
                out.append(take(Kind.PNAME));
                String to = peek() == null ? "" : peek().text;
                out.append(take(Kind.IRI));
                prefixes.put(name.substring(0, name.length() - 1), to.substring(1, to.length() - 1));
            } else {
                break;
            }
        }
        if (word("SELECT")) {
            out.append(select());
        } else if (word("CONSTRUCT")) {
            out.append(construct());
        } else if (word("DESCRIBE")) {
            out.append(take());
            while (peek() != null && !word("FROM") && !word("WHERE") && !punct("{")) {
                out.append(take());
            }
            out.append(dataset());
            if (word("WHERE") || punct("{")) {
                out.append(where());
            }
            out.append(modifiers());
        } else if (word("ASK")) {
            out.append(take()).append(dataset()).append(where()).append(modifiers());
        } else {
            throw new NotUnderstood();
        }
        if (word("VALUES")) {
            out.append(values());
        }
        if (peek() != null) {
            throw new NotUnderstood();
        }
        int end = toks.get(toks.size() - 1).to;
        return out.append(src, end, src.length()).toString();
    }

    private String dataset() {
        StringBuilder out = new StringBuilder();
        while (word("FROM")) {
            out.append(take());
            if (word("NAMED")) {
                out.append(take());
            }
            out.append(take());
        }
        return out.toString();
    }

    private String select() {
        StringBuilder out = new StringBuilder(takeWord("SELECT"));
        if (word("DISTINCT") || word("REDUCED")) {
            out.append(take());
        }
        if (punct("*")) {
            out.append(take());
        } else {
            for (;;) {
                if (at(Kind.VAR) || punct(",")) {
                    out.append(take());
                } else if (punct("(")) {
                    out.append(take()).append(expression());
                    if (word("AS")) {
                        out.append(take()).append(take(Kind.VAR));
                    }
                    out.append(take(")"));
                } else if (startsCall()) {
                    out.append(primary());
                } else {
                    break;
                }
            }
        }
        out.append(dataset()).append(where()).append(modifiers());
        if (word("VALUES")) {
            out.append(values());
        }
        return out.toString();
    }

    private String where() {
        return (word("WHERE") ? take() : "") + group();
    }

    private String modifiers() {
        StringBuilder out = new StringBuilder();
        if (word("GROUP")) {
            out.append(take()).append(takeWord("BY"));
            for (;;) {
                if (punct("(")) {
                    out.append(take()).append(expression());
                    if (word("AS")) {
                        out.append(take()).append(take(Kind.VAR));
                    }
                    out.append(take(")"));
                } else if (at(Kind.VAR)) {
                    out.append(take());
                } else if (startsCall()) {
                    out.append(primary());
                } else {
                    break;
                }
            }
        }
        if (word("HAVING")) {
            out.append(take());
            while (punct("(") || startsCall()) {
                out.append(constraint());
            }
        }
        if (word("ORDER")) {
            out.append(orderBy());
        }
        while (word("LIMIT") || word("OFFSET")) {
            out.append(take()).append(take());
        }
        return out.toString();
    }

    private String orderBy() {
        StringBuilder out = new StringBuilder(takeWord("ORDER")).append(takeWord("BY"));
        for (;;) {
            if (word("ASC") || word("DESC")) {
                out.append(take()).append(constraint());
            } else if (at(Kind.VAR)) {
                out.append(take());
            } else if (punct("(") || startsCall()) {
                out.append(constraint());
            } else {
                return out.toString();
            }
        }
    }

    /** Words that may stand before a parenthesis and call nothing. */
    private static final Set<String> NOT_CALLS = Set.of("HAVING", "ORDER", "VALUES", "WHERE", "LIMIT", "OFFSET", "FROM", "AS");

    private boolean startsCall() {
        Tok t = peek();
        if (t == null || (t.kind == Kind.WORD && NOT_CALLS.contains(t.text.toUpperCase(Locale.ROOT)))) {
            return false;
        }
        return switch (t.kind) {
            case WORD -> punct(1, "(") || word("EXISTS") || (word("NOT") && word(1, "EXISTS"));
            case IRI, PNAME -> punct(1, "(");
            default -> false;
        };
    }

    private String constraint() {
        return punct("(") ? take() + expression() + take(")") : primary();
    }

    /** {@code VALUES}, copied: its parentheses are rows. */
    private String values() {
        StringBuilder out = new StringBuilder(takeWord("VALUES"));
        while (!punct("{")) {
            out.append(take());
        }
        return out.append(balanced()).toString();
    }

    /** From an opening bracket to the one that closes it, copied. */
    private String balanced() {
        StringBuilder out = new StringBuilder();
        int depth = 0;
        do {
            Tok t = peek();
            if (t == null) {
                throw new NotUnderstood();
            }
            if (t.kind == Kind.PUNCT) {
                switch (t.text) {
                    case "(", "[", "{", "{|", "<<(", "<<" -> depth++;
                    case ")", "]", "}", "|}", ")>>", ">>" -> depth--;
                    default -> { }
                }
            }
            out.append(take());
        } while (depth > 0);
        return out.toString();
    }

    private static final Set<String> GROUP_WORDS = Set.of("OPTIONAL", "MINUS", "LATERAL", "SEMIJOIN", "ANTIJOIN", "EXISTS");

    private String group() {
        StringBuilder out = new StringBuilder(take("{"));
        if (word("SELECT")) {
            return out.append(select()).append(take("}")).toString();
        }
        while (!punct("}")) {
            Tok t = peek();
            if (t == null) {
                throw new NotUnderstood();
            }
            String w = t.kind == Kind.WORD ? t.text.toUpperCase(Locale.ROOT) : "";
            if (punct(".")) {
                out.append(take());
            } else if (w.equals("FILTER")) {
                out.append(take()).append(constraint());
            } else if (w.equals("BIND") && punct(1, "(")) {
                out.append(take()).append(take()).append(expression()).append(takeWord("AS")).append(take(Kind.VAR)).append(take(")"));
            } else if (w.equals("LET") && punct(1, "(")) {
                out.append(take()).append(take()).append(take(Kind.VAR)).append(take(":=")).append(expression()).append(take(")"));
            } else if (w.equals("UNFOLD") && punct(1, "(")) {
                out.append(take()).append(take()).append(expression()).append(takeWord("AS")).append(take(Kind.VAR));
                if (punct(",")) {
                    out.append(take()).append(take(Kind.VAR));
                }
                out.append(take(")"));
            } else if (w.equals("UNNEST") && punct(1, "(")) {
                out.append(unnest());
            } else if (GROUP_WORDS.contains(w)) {
                out.append(take()).append(group());
            } else if (w.equals("NOT") && word(1, "EXISTS")) {
                out.append(take()).append(take()).append(group());
            } else if (w.equals("GRAPH")) {
                out.append(take()).append(take()).append(group());
            } else if (w.equals("SERVICE")) {
                out.append(take());
                if (word("SILENT")) {
                    out.append(take());
                }
                out.append(take()).append(group());
            } else if (w.equals("VALUES")) {
                out.append(values());
            } else if (punct("{")) {
                out.append(group());
                while (word("UNION")) {
                    out.append(take()).append(group());
                }
            } else {
                out.append(statement());
            }
        }
        return out.append(take("}")).toString();
    }

    private String unnest() {
        String lead = lead();
        takeWord("UNNEST");
        take("(");
        String e = expression();
        if (!word("AS")) {
            throw wrong("UNNEST names its member with AS: UNNEST(expr AS ?member AT ?position)");
        }
        take();
        String member = plainVar();
        String position = "";
        if (word("AT")) {
            take();
            position = " " + plainVar();
        }
        if (!punct(")")) {
            throw wrong("UNNEST(expr AS ?member AT ?position) ends here");
        }
        take();
        changed = true;
        String u = "?" + INTERNAL + "u" + next++;
        return lead + "BIND (" + e + " AS " + u + ") LATERAL { " + u + " " + iri(SeqVocab.MEMBERS) + " ( " + member + position + " ) }";
    }

    private String plainVar() {
        if (!at(Kind.VAR)) {
            throw wrong("a variable is expected");
        }
        take();
        return toks.get(pos - 1).text;
    }

    // ---------------------------------------------------------------- triples

    /** One subject with its properties, then the triples its sequences and their blank nodes need. */
    private String statement() {
        List<String> outer = after;
        after = new ArrayList<>();
        StringBuilder out = new StringBuilder();
        boolean alone = false;
        boolean collection = false;
        if (punct("(")) {
            collection = !subjectIsArguments();
            out.append(collection ? sequence() : balanced());
        } else if (punct("[")) {
            out.append(blankNode());
            alone = true;
        } else if (punct("<<(") || punct("<<")) {
            out.append(balanced());
            alone = true;
        } else {
            out.append(term());
        }
        String properties = properties(false);
        if (properties.isEmpty() && collection) {
            // A collection by itself, { ( ?x ) }: a term, which states nothing. What its blank nodes say stays.
            List<String> stated = after.subList(1, after.size());
            String rest = stated.isEmpty() ? " {}" : " " + String.join(" . ", stated);
            after = outer;
            return rest;
        }
        if (properties.isEmpty() && !alone) {
            throw new NotUnderstood();
        }
        out.append(properties);
        for (String a : after) {
            out.append(" . ").append(a);
        }
        after = outer;
        return out.toString();
    }

    /** Whether the collection that starts here is the subject of a property function. */
    private boolean subjectIsArguments() {
        int start = pos;
        balanced();
        boolean yes = peek() != null && isPropertyFunction(peek());
        pos = start;
        return yes;
    }

    private boolean isPropertyFunction(Tok verb) {
        if (verb.kind == Kind.IRI) {
            return propertyFunction.test(verb.text.substring(1, verb.text.length() - 1));
        }
        if (verb.kind != Kind.PNAME) {
            return false;
        }
        int colon = verb.text.indexOf(':');
        String ns = prefixes.get(verb.text.substring(0, colon));
        return ns != null && propertyFunction.test(ns + verb.text.substring(colon + 1).replace("\\", ""));
    }

    private String term() {
        Tok t = peek();
        if (t == null) {
            throw new NotUnderstood();
        }
        switch (t.kind) {
            case VAR, IRI, PNAME, NUM, BNODE:
                return take();
            case STR:
                String s = take();
                if (at(Kind.LANG)) {
                    return s + take();
                }
                return punct("^^") ? s + take() + take() : s;
            case WORD:
                if (word("true") || word("false")) {
                    return take();
                }
                throw new NotUnderstood();
            case PUNCT:
                if ((punct("+") || punct("-")) && peek(1) != null && peek(1).kind == Kind.NUM) {
                    return take() + take();
                }
                throw new NotUnderstood();
            default:
                throw new NotUnderstood();
        }
    }

    private String blankNode() {
        return take("[") + properties(false) + take("]");
    }

    /** Verbs and their objects; empty if no verb starts here. In a template, a sequence is made, not matched. */
    private String properties(boolean template) {
        StringBuilder out = new StringBuilder();
        while (startsVerb()) {
            int start = pos;
            out.append(verb());
            boolean arguments = pos == start + 1 && isPropertyFunction(toks.get(start));
            out.append(object(arguments, template));
            while (punct(",")) {
                out.append(take()).append(object(arguments, template));
            }
            if (!punct(";")) {
                break;
            }
            while (punct(";")) {
                out.append(take());
            }
        }
        return out.toString();
    }

    private boolean startsVerb() {
        Tok t = peek();
        if (t == null) {
            return false;
        }
        return switch (t.kind) {
            case VAR, IRI, PNAME -> true;
            case WORD -> t.text.equals("a") || startsPathFunction();
            case PUNCT -> t.text.equals("(") || t.text.equals("^") || t.text.equals("!");
            default -> false;
        };
    }

    /** ARQ's {@code DISTINCT(path)}, {@code MULTI(path)} and {@code SHORTEST(path)}. */
    private boolean startsPathFunction() {
        return (word("DISTINCT") || word("MULTI") || word("SHORTEST")) && punct(1, "(");
    }

    /** A variable or a property path, copied. */
    private String verb() {
        if (at(Kind.VAR)) {
            return take();
        }
        StringBuilder out = new StringBuilder();
        for (;;) {
            while (punct("^") || punct("!")) {
                out.append(take());
            }
            if (punct("(")) {
                out.append(balanced());
            } else if (startsPathFunction()) {
                out.append(take()).append(balanced());
            } else if (at(Kind.IRI) || at(Kind.PNAME) || (at(Kind.WORD) && peek().text.equals("a"))) {
                out.append(take());
            } else {
                throw new NotUnderstood();
            }
            if (punct("*") || punct("+") || punct("?")) {
                out.append(take());
            } else if (punct("{") && peek(1) != null && (peek(1).kind == Kind.NUM || punct(1, ","))) {
                out.append(balanced());
            }
            if (punct("/") || punct("|")) {
                out.append(take());
            } else if (!punct("^")) {
                return out.toString();
            }
        }
    }

    private String object(boolean arguments, boolean template) {
        StringBuilder out = new StringBuilder();
        if (punct("(")) {
            out.append(arguments ? balanced() : template ? templateSequence() : sequence());
        } else if (punct("[")) {
            out.append(take()).append(properties(template)).append(take("]"));
        } else if (punct("<<(") || punct("<<")) {
            out.append(balanced());
        } else {
            out.append(template ? templateTerm() : term());
        }
        for (;;) {
            if (punct("~")) {
                out.append(take());
                if (at(Kind.VAR) || at(Kind.IRI) || at(Kind.PNAME) || at(Kind.BNODE)) {
                    out.append(take());
                }
            } else if (punct("{|")) {
                out.append(take()).append(properties(template)).append(take("|}"));
            } else {
                return out.toString();
            }
        }
    }

    /** A sequence pattern: the blank node in its place; its elements go after the statement. */
    private String sequence() {
        String lead = lead();
        changed = true;
        String node = "_:" + NODE + next++;
        int place = after.size();       // before whatever its elements add: they are bound by it
        after.add(null);
        StringBuilder elements = new StringBuilder(iri(SeqVocab.SEQUENCE));
        elements(elements);
        after.set(place, node + " " + iri(SeqVocab.MATCH) + " ( " + elements + " )");
        return lead + node;
    }

    /** The elements of the collection that starts here, each after the tag that says what it is ({@link SequencePatterns}). */
    private void elements(StringBuilder out) {
        take("(");
        while (!punct(")")) {
            Tok t = peek();
            if (t == null) {
                throw new NotUnderstood();
            }
            int start = pos;
            if (t.kind == Kind.GAP) {
                take();
                out.append(' ').append(iri(SeqVocab.GAP));
            } else if (t.kind == Kind.NAMED_GAP) {
                take();
                out.append(' ').append(iri(SeqVocab.RUN)).append(' ').append(t.text.substring(3));
            } else if (word("undef")) {
                take();
                out.append(' ').append(iri(SeqVocab.UNDEF));
            } else if (punct("(")) {
                out.append(' ').append(iri(SeqVocab.OPEN));
                elements(out);
                out.append(' ').append(iri(SeqVocab.CLOSE));
            } else if (punct("[")) {
                take();
                String node = "_:" + NODE + next++;
                int place = after.size();
                after.add(null);
                String properties = properties(false);
                take("]");
                if (properties.isEmpty()) {
                    after.remove(place);
                } else {
                    after.set(place, node + " " + properties);
                }
                out.append(' ').append(iri(SeqVocab.VARIABLE)).append(' ').append(node);
            } else if (punct("<<(")) {
                tripleTerm(out);
            } else if (punct("<<")) {
                Tok reifier = reifiedTriple();
                out.append(' ').append(tag(reifier)).append(' ').append(reifier.text);
            } else {
                term();
                out.append(' ').append(tag(t)).append(' ').append(plain(start, pos));
            }
        }
        take(")");
    }

    private void tripleTerm(StringBuilder out) {
        take("<<(");
        out.append(' ').append(iri(SeqVocab.TRIPLE));
        for (int i = 0; i < 3; i++) {
            if (punct("<<(")) {
                tripleTerm(out);
                continue;
            }
            int start = pos;
            if (i == 1 && word("a")) {
                take();
            } else {
                term();
            }
            out.append(' ').append(tag(toks.get(start))).append(' ').append(plain(start, pos));
        }
        take(")>>");
    }

    /**
     * What an element is as written. Evaluation may put a value in a variable's place (GRAPH ?g, LATERAL), and
     * a variable bound to a value still meets an empty slot, where a constant does not (rdf-undef §3).
     */
    private static String tag(Tok t) {
        return iri(t.kind == Kind.VAR || t.kind == Kind.BNODE ? SeqVocab.VARIABLE : SeqVocab.VALUE);
    }

    /** {@code << s p o ~ r >>} as an element: the reifier r, the triple itself a statement of its own. */
    private Tok reifiedTriple() {
        int start = pos;
        balanced();
        int close = pos - 1;
        int tilde = -1;
        for (int i = start, depth = 0; i < close; i++) {
            Tok t = toks.get(i);
            if (t.kind == Kind.PUNCT) {
                switch (t.text) {
                    case "<<", "<<(" -> depth++;
                    case ">>", ")>>" -> depth--;
                    case "~" -> tilde = depth == 1 ? i : tilde;
                    default -> { }
                }
            }
        }
        if (tilde >= 0 && tilde + 1 < close) {
            after.add(plain(start, pos));
            return toks.get(tilde + 1);
        }
        Tok node = new Tok(Kind.BNODE, "_:" + NODE + next++, 0, 0);
        after.add(plain(start, close) + (tilde >= 0 ? " " : " ~ ") + node.text + " >>");
        return node;
    }

    // ---------------------------------------------------------------- templates

    private String construct() {
        StringBuilder out = new StringBuilder(takeWord("CONSTRUCT"));
        if (!punct("{")) {
            // CONSTRUCT WHERE { triples }: the pattern is the template too.
            String from = dataset();
            String where = takeWord("WHERE");
            int start = pos;
            boolean had = changed;
            changed = false;
            String pattern = group();
            if (!changed) {
                changed = had;
                return out.append(from).append(where).append(pattern).append(modifiers()).toString();
            }
            int end = pos;
            pos = start;
            String template = template();
            pos = end;
            return out.append(template).append(from).append(where).append(bound(pattern, false)).append(modifiers()).toString();
        }
        out.append(template()).append(dataset());
        if (word("WHERE")) {
            out.append(take());
        }
        boolean subSelect = word(1, "SELECT");
        String where = group();
        int start = pos;
        String modifiers = modifiers();
        if (!binds.isEmpty() && pos > start && toks.get(start).text.equalsIgnoreCase("GROUP")) {
            // The template sees the groups' keys, so its sequences are made from the groups: they go in a sub-SELECT.
            return out.append(" { { SELECT ").append(String.join(" ", groupKeys(start))).append(" WHERE ").append(where)
                    .append(modifiers).append(" } ").append(String.join(" ", binds)).append(" }").toString();
        }
        return out.append(bound(where, subSelect)).append(modifiers).toString();
    }

    /** The variables that the GROUP BY at token {@code from} groups by: its {@code ?x}s and {@code ( ... AS ?x )}s. */
    private Set<String> groupKeys(int from) {
        Set<String> keys = new LinkedHashSet<>();
        for (int i = from + 2, depth = 0; i < pos; i++) {
            Tok t = toks.get(i);
            if (t.kind == Kind.PUNCT) {
                depth += t.text.equals("(") ? 1 : t.text.equals(")") ? -1 : 0;
            } else if (depth == 0 && t.kind == Kind.WORD
                    && List.of("HAVING", "ORDER", "LIMIT", "OFFSET").contains(t.text.toUpperCase(Locale.ROOT))) {
                break;
            } else if (t.kind == Kind.VAR && (depth == 0
                    || depth == 1 && toks.get(i - 1).kind == Kind.WORD && toks.get(i - 1).text.equalsIgnoreCase("AS"))) {
                keys.add("?" + t.text.substring(1));
            }
        }
        if (keys.isEmpty()) {
            keys.add("( 1 AS ?" + INTERNAL + "k )");
        }
        return keys;
    }

    /** {@code group} with the BINDs the template needs at its end. */
    private String bound(String group, boolean subSelect) {
        if (binds.isEmpty()) {
            return group;
        }
        String end = " " + String.join(" ", binds) + " }";
        return subSelect ? " {" + group + end : group.substring(0, group.length() - 1) + end;
    }

    private String template() {
        // A blank node inside a sequence is made by the WHERE clause, once for each solution, so every
        // place of the template that names it must name that variable: find those labels first.
        int start = pos;
        for (int i = pos, depth = 0, seq = 0; i < toks.size(); i++) {
            Tok t = toks.get(i);
            if (t.kind == Kind.PUNCT) {
                switch (t.text) {
                    case "{", "{|" -> depth++;
                    case "}", "|}" -> depth--;
                    case "(" -> seq++;
                    case ")" -> seq--;
                    default -> { }
                }
                if (depth == 0) {
                    break;
                }
            } else if (t.kind == Kind.BNODE && seq > 0) {
                templateNodes.computeIfAbsent(t.text, k -> freshNode());
            }
        }
        pos = start;
        return templateGroup();
    }

    private String freshNode() {
        String v = "?" + INTERNAL + "n" + next++;
        binds.add("BIND ( BNODE() AS " + v + " )");
        return v;
    }

    private String templateGroup() {
        StringBuilder out = new StringBuilder(take("{"));
        while (!punct("}")) {
            if (punct(".")) {
                out.append(take());
            } else if (word("GRAPH")) {
                out.append(take()).append(take()).append(templateGroup());
            } else if (punct("{")) {
                out.append(templateGroup());
            } else {
                List<String> outer = after;
                after = new ArrayList<>();
                if (punct("(")) {
                    out.append(templateSequence());
                } else if (punct("[")) {
                    out.append(take()).append(properties(true)).append(take("]"));
                } else if (punct("<<(") || punct("<<")) {
                    out.append(balanced());
                } else {
                    out.append(templateTerm());
                }
                out.append(properties(true));
                for (String a : after) {
                    out.append(" . ").append(a);
                }
                after = outer;
            }
        }
        return out.append(take("}")).toString();
    }

    private String templateTerm() {
        if (at(Kind.BNODE) && templateNodes.containsKey(peek().text)) {
            String lead = lead();
            String v = templateNodes.get(peek().text);
            take();
            return lead + v;
        }
        return term();
    }

    /** A template's sequence: the variable that a BIND in the WHERE clause gives it. */
    private String templateSequence() {
        String lead = lead();
        String made = templateElements();
        String v = "?" + INTERNAL + "t" + next++;
        binds.add("BIND ( " + made + " AS " + v + " )");
        changed = true;
        return lead + v;
    }

    private String templateElements() {
        take("(");
        List<String> args = new ArrayList<>();
        while (!punct(")")) {
            Tok t = peek();
            if (t == null) {
                throw new NotUnderstood();
            }
            int start = pos;
            if (t.kind == Kind.GAP || t.kind == Kind.NAMED_GAP) {
                throw wrong("a gap is a pattern, and a template makes a sequence: it may not hold one");
            } else if (word("undef")) {
                take();
                args.add(iri(SeqVocab.UNDEF));
            } else if (punct("(")) {
                args.add(templateElements());
            } else if (punct("[")) {
                take();
                String v = freshNode();
                String properties = properties(true);
                take("]");
                if (!properties.isEmpty()) {
                    after.add(v + " " + properties);
                }
                args.add(v);
            } else if (punct("<<(")) {
                balanced();
                args.add(plain(start, pos));
            } else if (t.kind == Kind.BNODE) {
                take();
                args.add(templateNodes.get(t.text));
            } else {
                term();
                args.add(plain(start, pos));
            }
        }
        take(")");
        return call(SeqVocab.MAKE, args.toArray(String[]::new));
    }

    // ---------------------------------------------------------------- expressions

    private String expression() {
        StringBuilder out = new StringBuilder(and());
        while (punct("||")) {
            out.append(take()).append(and());
        }
        return out.toString();
    }

    private String and() {
        StringBuilder out = new StringBuilder(relational());
        while (punct("&&")) {
            out.append(take()).append(relational());
        }
        return out.toString();
    }

    private String relational() {
        String left = additive();
        for (String op : new String[] {"=", "!=", "<", ">", "<=", ">="}) {
            if (punct(op)) {
                return left + take() + additive();
            }
        }
        boolean negated = word("NOT") && word(1, "IN");
        if (negated || word("IN")) {
            String in = (negated ? take() : "") + take();
            if (punct("(")) {       // SPARQL's own IN, a list of expressions
                return left + in + arguments();
            }
            changed = true;
            return " " + call(negated ? SeqVocab.NOT_IN : SeqVocab.IN, left, additive());
        }
        return left;
    }

    private String additive() {
        StringBuilder out = new StringBuilder(multiplicative());
        while (punct("+") || punct("-")) {
            out.append(take()).append(multiplicative());
        }
        return out.toString();
    }

    private String multiplicative() {
        StringBuilder out = new StringBuilder(unary());
        while (punct("*") || punct("/") || word("DIV") || word("IDIV") || word("MOD")) {
            out.append(take()).append(unary());
        }
        return out.toString();
    }

    private String unary() {
        if (punct("!") || punct("+") || punct("-")) {
            return take() + unary();
        }
        String base = primary();
        while (punct("[")) {        // s[i], s[m...n], s[m...], s[...n]
            base = indexed(base);
        }
        return base;
    }

    private String indexed(String base) {
        take("[");
        changed = true;
        String open = iri(SeqVocab.END);
        String first = at(Kind.GAP) || at(Kind.NAMED_GAP) ? null : expression();
        String second;
        if (at(Kind.NAMED_GAP)) {
            // "...?n" is a named gap to the lexer: here it is the gap of a slice, and the variable ?n begins its end.
            Tok t = peek();
            toks.set(pos, new Tok(Kind.VAR, t.text.substring(3), t.from + 3, t.to));
            toks.add(pos, new Tok(Kind.GAP, "...", t.from, t.from + 3));
        }
        if (!at(Kind.GAP)) {
            if (first == null || !punct("]")) {
                throw wrong("an index ends with ]");
            }
            take();
            return " " + call(SeqVocab.AT, base, first);
        }
        take();
        second = punct("]") ? null : expression();
        if (first == null && second == null) {
            throw wrong("a slice has at least one end: s[m...n], s[m...] or s[...n]");
        }
        if (!punct("]")) {
            throw wrong("a slice ends with ]");
        }
        take();
        return " " + call(SeqVocab.SLICE, base, first == null ? open : first, second == null ? open : second);
    }

    /** What a call has in parentheses: expressions, and what aggregates add to them. */
    private String arguments() {
        StringBuilder out = new StringBuilder(take("("));
        while (!punct(")")) {
            if (punct(",") || word("DISTINCT") || punct("*")) {
                out.append(take());
            } else if (punct(";")) {
                out.append(take()).append(take(Kind.WORD)).append(take("=")).append(take(Kind.STR));
            } else if (word("ORDER")) {
                out.append(orderBy());
            } else if (word("AS") && peek(1) != null) {
                out.append(take()).append(take());
            } else {
                out.append(expression());
            }
        }
        return out.append(take(")")).toString();
    }

    private String primary() {
        Tok t = peek();
        if (t == null) {
            throw new NotUnderstood();
        }
        switch (t.kind) {
            case PUNCT:
                if (punct("(")) {
                    return take() + expression() + take(")");
                }
                if (punct("<<(") || punct("<<")) {
                    return balanced();
                }
                throw new NotUnderstood();
            case VAR, NUM, STR, BNODE:
                return term();
            case IRI, PNAME:
                return take() + (punct("(") ? arguments() : "");
            case WORD:
                break;
            default:
                throw new NotUnderstood();
        }
        if (word("true") || word("false")) {
            return take();
        }
        if (word("NOT") && word(1, "EXISTS")) {
            return take() + take() + group();
        }
        if (word("EXISTS")) {
            return take() + group();
        }
        boolean call = punct(1, "(");
        if (call && word("SEQ")) {
            return make();
        }
        if (call && (word("SEQLEN") || word("isSEQ"))) {
            String lead = lead();
            String function = word("SEQLEN") ? SeqVocab.LENGTH : SeqVocab.IS;
            take();
            changed = true;
            return lead + iri(function) + arguments();
        }
        if (word("AGG") && peek(1) != null && (peek(1).kind == Kind.IRI || peek(1).kind == Kind.PNAME)) {
            return take() + take() + arguments();
        }
        if (call) {
            return take() + arguments();
        }
        throw new NotUnderstood();
    }

    /** {@code SEQ(...)}: {@code undef} is a slot, and so is a variable alone that is not bound ({@link SeqFunctions}). */
    private String make() {
        String lead = lead();
        take();
        take("(");
        changed = true;
        List<String> args = new ArrayList<>();
        while (!punct(")")) {
            if (word("undef")) {
                take();
                args.add(iri(SeqVocab.UNDEF));
            } else {
                args.add(expression());
            }
            if (punct(",")) {
                take();
            } else if (!punct(")")) {
                throw new NotUnderstood();
            }
        }
        take(")");
        return lead + call(SeqVocab.MAKE, args.toArray(String[]::new));
    }
}
