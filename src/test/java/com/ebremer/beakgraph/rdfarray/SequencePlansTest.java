package com.ebremer.beakgraph.rdfarray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import com.ebremer.beakgraph.hdf5.jena.PatternMatchBG;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.query.ARQ;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.riot.Lang;
import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.DatasetGraphFactory;
import org.apache.jena.sparql.core.Var;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.exec.QueryExec;
import org.apache.jena.sparql.expr.NodeValue;
import org.apache.jena.sparql.util.Context;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Sequence patterns and UNNEST in Jena's plans ({@link SeqAlgebra}): an empty slot leaves a variable unbound,
 * and Jena's optimizer takes a property function's variables to be bound always. So a filter must not run
 * before a later pattern has bound the variable, and what reads a plan's variables must see those in a pattern.
 */
class SequencePlansTest {

    private static final String PREFIX = "PREFIX : <http://example/> ";
    private static final String DATA = """
        PREFIX : <http://example/>
        :x :p (1 undef 3) ; :q (undef 2) ; :w 5 .
        :y :p (1 2 3) ; :q (2 2) ; :w 2 ; :k :y .
        :z :p (undef undef) ; :q () ; :w 3 .
        :u :p ((1 undef) (undef 1) :a) ; :k :y .
        :v :p (:x :y :z) ; :k :x .
        :t :p (:x undef :z) , (3 3 3) , () ; :w 3 .
        """;

    @TempDir
    static Path dir;
    private static RdfArrayStores stores;
    private static Graph data;

    @BeforeAll
    static void open() {
        stores = new RdfArrayStores(dir);
        data = stores.graph(DATA, Lang.TURTLE);
    }

    @AfterAll
    static void close() throws Exception {
        stores.closeAll();
    }

    private static List<String> rows(String query, Predicate<Binding> keep) {
        List<String> out = new ArrayList<>();
        try (QueryExec qe = RdfArrayStores.exec(data).query(QueryFactory.create(PREFIX + query)).build()) {
            List<String> vars = new ArrayList<>(QueryFactory.create(PREFIX + query).getResultVars());
            qe.select().forEachRemaining(b -> {
                if (keep.test(b)) {
                    StringBuilder sb = new StringBuilder();
                    vars.forEach(v -> sb.append(v).append('=').append(b.get(v)).append(' '));
                    out.add(sb.toString());
                }
            });
        }
        out.sort(null);
        return out;
    }

    private static List<String> rows(String query) {
        return rows(query, b -> true);
    }

    private static Predicate<Binding> b(Predicate<Node> test) {
        return row -> row.get(Var.alloc("b")) != null && test.test(row.get(Var.alloc("b")));
    }

    private static Predicate<Binding> integer(Predicate<Integer> test) {
        return b(n -> {
            NodeValue nv = n.isLiteral() ? NodeValue.makeNode(n) : null;
            return nv != null && nv.isInteger() && test.test(nv.getInteger().intValue());
        });
    }

    /**
     * A group's FILTER is on the group's solutions: what it keeps of the rows the group has without it, filtered
     * here and not by the engine. The Jena fork ran these filters where the pattern with the slot ended, and
     * lost or kept rows by a ?b that was not yet bound.
     */
    @Test
    void aFilterWaitsForTheVariableASlotLeftUnbound() {
        check("?s :p (?a ?b ?c) . ?s :w ?b", "?b = 5", integer(v -> v == 5));
        check("?s :p (?a ?b ?c) . ?t :w ?b", "?b > 1", integer(v -> v > 1));
        check("?s :p (?a ?b ?c) . ?t :w ?b", "?b = 2 || ?b = 5", integer(v -> v == 2 || v == 5));
        check("?s :p (?a ?b ?c) . ?t :w ?b", "?b IN (2, 5)", integer(v -> v == 2 || v == 5));
        check("?s :p (?a ?b ?c) . ?s :w ?b", "!BOUND(?b)", row -> row.get(Var.alloc("b")) == null);
        check("?s :p (?a ?b ?c) . ?t :k ?b", "?b = :y", b(n -> n.isURI() && n.getURI().endsWith("/y")));
        check("?s :p (?a ?b ?c) . ?t :k ?b", "sameTerm(?b, :y)", b(n -> n.isURI() && n.getURI().endsWith("/y")));
        check("{ ?s :p (?a ?b ?c) } { ?t :w ?b }", "?b = 5", integer(v -> v == 5));
        check("?s :p (?a ?b ?c) VALUES ?b { 2 5 }", "?b = 5", integer(v -> v == 5));
        check("?s :p (?a ?b ?c) . ?t :p (?d ?b ?e)", "?b = 2", integer(v -> v == 2));
        check("?s :p (?a ?b ?c) OPTIONAL { ?t :w ?b }", "?b = 5", integer(v -> v == 5));
        check("{ SELECT DISTINCT ?b { ?s :p (?a ?b ?c) } } ?t :w ?b", "?b > 2", integer(v -> v > 2));
        check("?s :p ?l UNNEST(?l AS ?b AT ?i) ?t :w ?b", "?b = 5", integer(v -> v == 5));
        check("?s :p ?l UNNEST(?l AS ?b AT ?i) VALUES ?b { 3 :x }", "?b = 3", integer(v -> v == 3));
        // Nothing else binds ?b: it stays unbound, and the filter drops the row.
        check("?s :p (?a ?b ?c)", "?b = 2", integer(v -> v == 2));
        check("?s :p (?a ?b ?c)", "?b = :y", b(n -> n.isURI() && n.getURI().endsWith("/y")));
    }

    private static void check(String group, String filter, Predicate<Binding> keep) {
        List<String> expected = rows("SELECT * { " + group + " }", keep);
        assertFalse(expected.isEmpty() && !filter.startsWith("!"), group + " says nothing about " + filter);
        assertEquals(expected, rows("SELECT * { " + group + " FILTER(" + filter + ") }"), group + " FILTER(" + filter + ")");
    }

    /** A variable bound by the row outside meets a slot in LATERAL as it does in a join; a constant does not. */
    @Test
    void lateralJoinsAsAJoinDoes() {
        assertEquals(rows("SELECT * { ?s :w ?b . ?s :p (?a ?b ?c) }"),
                rows("SELECT * { ?s :w ?b LATERAL { ?s :p (?a ?b ?c) } }"));
        assertEquals(4, rows("SELECT * { ?s :w ?b LATERAL { ?s :p (?a ?b ?c) } }").size());
        assertEquals(1, rows("SELECT * { ?s :p (1 2 ?c) }").size());
    }

    /** MINUS compares on the variables inside a pattern: :x has 5 where its pattern's ?b is 4. */
    @Test
    void minusSeesTheVariablesOfAPattern() {
        Graph g = stores.graph(PREFIX + ":x :p (1 4 3) ; :w 5 . :y :p (1 2 3) ; :w 2 . :z :w 3 .", Lang.TURTLE);
        try (QueryExec qe = RdfArrayStores.exec(g).query(QueryFactory.create(PREFIX
                + "SELECT ?s { ?s :w ?b MINUS { ?s :p (?a ?b ?c) } } ORDER BY ?s")).build()) {
            List<String> left = new ArrayList<>();
            qe.select().forEachRemaining(row -> left.add(row.get("s").getLocalName()));
            assertEquals(List.of("x", "z"), left);
        }
    }

    @Test
    void aPatternAtTheEndOfAPathMatches() {
        assertEquals(rows("SELECT * { { ?s :p (?a ?b) } UNION { ?s :q (?a ?b) } }"), rows("SELECT * { ?s (:p|:q) (?a ?b) }"));
        assertFalse(rows("SELECT * { ?s (:p|:q) (?a ?b) }").isEmpty());
    }

    /** Each pattern goes back into its graph pattern, one pattern for all of them, so the engine plans and matches on ids. */
    @Test
    void patternsAreFoldedIntoOneGraphPattern() {
        Op op = RdfArrayStores.algebra(QueryFactory.create(PREFIX
                + "SELECT * { ?s :p ( ?a ... [ :q ( ?z ) ] ) ; :q ( 1 ) . ?a :r ?b }"));
        String text = op.toString();
        assertFalse(text.contains(SeqVocab.MATCH), text);
        assertEquals(1, text.split("\\(bgp", -1).length - 1, text);

        long onIds = PatternMatchBG.HITS.get();
        long onTerms = PatternMatchBG.DELEGATED.get();
        rows("SELECT * { ?s :p (?a ?b ?c) . ?s :w ?w }");
        assertEquals(onIds + 1, PatternMatchBG.HITS.get());
        assertEquals(onTerms, PatternMatchBG.DELEGATED.get());
    }

    /** The filters are let through as before when no slot can be met: only such a query pays for one. */
    @Test
    void onlyAQueryThatNeedsItLosesFilterPlacement() {
        assertTrue(placed("SELECT * { ?s :p (?a ?b ?c) . ?t :w ?b FILTER(?b = 5) }", false));
        assertFalse(placed("SELECT * { ?s :p (?a ?b ?c) . ?t :w ?b FILTER(?b = 5) }", true));
        assertTrue(placed("SELECT * { ?s :p (?a ?b ?c) . ?t :w ?d FILTER(?b = 5) }", true), "nothing else binds ?b");
        assertTrue(placed("SELECT * { ?s :p ?l UNNEST(?l AS ?m AT ?i) UNNEST(?m AS ?n AT ?j) FILTER(?i = 1) }", true));
        assertFalse(placed("SELECT * { ?s :p ?l UNNEST(?l AS ?m) ?t :w ?m FILTER(?m = 1) }", false));
        assertTrue(placed("SELECT * { ?s :p ?l FILTER(?l = 1) }", true), "no sequence pattern");
    }

    private static boolean placed(String query, boolean slots) {
        Context context = ARQ.getContext().copy();
        SeqAlgebra.prepare(org.apache.jena.sparql.algebra.Algebra.compile(QueryFactory.create(PREFIX + query)), context, slots);
        return context.isTrueOrUndef(ARQ.optFilterPlacement);
    }

    /** Over a dataset that is not a BeakGraph the property function matches on terms. */
    @Test
    void anInMemoryDatasetIsMatchedOnTerms() {
        DatasetGraph memory = DatasetGraphFactory.create();
        data.find().forEachRemaining(t -> memory.getDefaultGraph().add(t));
        for (String q : List.of("SELECT * { ?s :p (?a ?b ?c) }", "SELECT * { ?s :p ( ... ?e ... ) . ?s :w ?w }",
                "SELECT * { ?s :p ( ?h ...?t ) }", "SELECT * { ?s :p ?l UNNEST(?l AS ?m AT ?i) }",
                "SELECT * { ?s :p ( ( ?a undef ) ... ) }")) {
            List<String> got = new ArrayList<>();
            try (QueryExec qe = QueryExec.dataset(memory).query(QueryFactory.create(PREFIX + q)).build()) {
                List<String> vars = QueryFactory.create(PREFIX + q).getResultVars();
                qe.select().forEachRemaining(row -> {
                    StringBuilder sb = new StringBuilder();
                    vars.forEach(v -> sb.append(v).append('=').append(row.get(v)).append(' '));
                    got.add(sb.toString());
                });
            }
            got.sort(null);
            assertEquals(rows(q), got, q);
            assertTrue(SeqTerms.enabled());
        }
    }
}
