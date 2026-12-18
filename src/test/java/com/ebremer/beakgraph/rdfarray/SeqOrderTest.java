package com.ebremer.beakgraph.rdfarray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.nio.file.Path;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.RandomAccess;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.riot.Lang;
import org.apache.jena.sparql.core.Var;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.engine.binding.BindingFactory;
import org.apache.jena.sparql.exec.QueryExec;
import org.apache.jena.sparql.expr.NodeValue;
import org.apache.jena.sparql.util.ExprUtils;
import org.apache.jena.sparql.util.NodeFactoryExtra;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** ORDER BY, MIN and MAX over sequences ({@link SeqOrder}), and what they and the functions read of one. */
class SeqOrderTest {

    private static final String PREFIX = "PREFIX : <http://example/> ";

    /** Each value's subject says its place in the order. */
    private static final String DATA = """
        PREFIX : <http://example/>
        :h :p ( 1 2 3 ) . :c :p "text" . :e :p ( undef ) . :a :p :iri . :g :p ( 1 2 ) . :i :p ( 1 10 ) .
        :b :p 7 . :k :p ( ( ) ) . :d :p ( ) . :f :p ( undef 1 ) . :j :p ( "a" ) . :l :p ( ( 1 ) ) .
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

    private static List<Binding> select(String query) {
        List<Binding> out = new ArrayList<>();
        try (QueryExec qe = RdfArrayStores.exec(data).query(QueryFactory.create(PREFIX + query)).build()) {
            qe.select().forEachRemaining(out::add);
        }
        return out;
    }

    private static String subjects(String query) {
        StringBuilder sb = new StringBuilder();
        select(query).forEach(b -> sb.append(b.get("s").getLocalName()));
        return sb.toString();
    }

    @Test
    void orderBy() {
        // The sequences last: the empty one, slots before terms, a prefix first. Elements by their syntax, as on
        // the Jena fork: ( "a" ), then ( 1 10 ) before ( 1 2 ).
        String order = subjects("SELECT ?s { ?s :p ?v } ORDER BY ?v");
        assertEquals("defjighkl", order.substring(3), order);
        assertEquals("abc", sorted(order.substring(0, 3)), order);
        assertEquals(new StringBuilder(order).reverse().toString(), subjects("SELECT ?s { ?s :p ?v } ORDER BY DESC(?v)"));
        assertEquals(order.substring(0, 5), subjects("SELECT ?s { ?s :p ?v } ORDER BY ?v LIMIT 5"));
        assertEquals("lkh", subjects("SELECT ?s { ?s :p ?v } ORDER BY DESC(?v) LIMIT 3"));
        assertEquals("ghkl", subjects("SELECT ?s { { SELECT * { ?s :p ?v } ORDER BY DESC(?v) LIMIT 4 } } ORDER BY ?v"));
    }

    private static String sorted(String s) {
        List<String> c = new ArrayList<>(List.of(s.split("")));
        Collections.sort(c);
        return String.join("", c);
    }

    /** Rows that are equal on the conditions are ordered by all their values, sequences among them. */
    @Test
    void rowsWithSequencesOrderByAnything() {
        assertEquals("abcdefghijkl", subjects("SELECT * { ?s :p ?v } ORDER BY ?s"));
        assertEquals("defghijkl", subjects("SELECT * { ?s :p ?v FILTER(isSEQ(?v)) } ORDER BY ?nothing").chars().sorted()
                .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append).toString());
        assertEquals("dejklfgih", subjects("SELECT * { ?s :p ?v FILTER(isSEQ(?v)) } ORDER BY SEQLEN(?v) ?s"));
    }

    @Test
    void minAndMax() {
        Binding all = select("SELECT (MIN(?v) AS ?min) (MAX(?v) AS ?max) (MAX(DISTINCT ?v) AS ?maxd) { ?s :p ?v FILTER(isSEQ(?v)) }").get(0);
        assertEquals(SeqTerms.create(), all.get("min"));
        assertEquals(SeqTerms.create(SeqTerms.create(NodeFactoryExtra.intToNode(1))), all.get("max"));
        assertEquals(all.get("max"), all.get("maxd"));
        assertEquals(all.get("max"), select("SELECT (MAX(?v) AS ?m) { ?s :p ?v }").get(0).get("m"), "after every other term");
        assertEquals(12, select("SELECT ?s (MAX(?v) AS ?m) { ?s :p ?v } GROUP BY ?s").size());
        // Through Jena's own grouping, not on ids: the rows come from an UNNEST. An empty slot leaves ?m unbound,
        // and an aggregate of an error is one.
        assertEquals(SeqTerms.create(NodeFactoryExtra.intToNode(1)),
                select("SELECT (MAX(?m) AS ?max) { ?s :p ?v UNNEST(?v AS ?m) FILTER(BOUND(?m)) }").get(0).get("max"));
        assertFalse(select("SELECT (MAX(?m) AS ?max) { ?s :p ?v UNNEST(?v AS ?m) }").get(0).contains("max"));
    }

    /** As on the Jena fork: an error, so the filter drops the row, and the rest of the query stands. */
    @Test
    void lessThanIsNotDefined() {
        assertEquals(0, select("SELECT * { ?s :p ?v FILTER(?v < SEQ(5)) }").size());
        assertFalse(select("SELECT * { :g :p ?v BIND(?v < SEQ(5) AS ?lt) }").get(0).contains("lt"));
    }

    /** The order of terms is one order: antisymmetric and transitive over a mix of them. */
    @Test
    void theOrderIsAnOrder() {
        List<Node> terms = new ArrayList<>();
        select("SELECT ?v { ?s :p ?v }").forEach(b -> terms.add(b.get("v")));
        terms.add(NodeFactory.createBlankNode("b"));
        terms.add(NodeFactory.createTripleTerm(NodeFactory.createURI("http://example/a"), NodeFactory.createURI("http://example/b"),
                NodeFactoryExtra.intToNode(1)));
        Random random = new Random(7);
        for (int i = 0; i < 30; i++) {
            List<Node> e = new ArrayList<>();
            for (int k = random.nextInt(4); k > 0; k--) {
                e.add(random.nextInt(5) == 0 ? SeqTerms.UNDEF : terms.get(random.nextInt(terms.size())));
            }
            terms.add(SeqTerms.create(e));
        }
        for (Node a : terms) {
            for (Node b : terms) {
                int ab = Integer.signum(SeqOrder.compareTerms(a, b));
                assertEquals(-ab, Integer.signum(SeqOrder.compareTerms(b, a)), a + " " + b);
                assertEquals(ab == 0, a.equals(b), a + " " + b);
                for (Node c : terms) {
                    if (ab <= 0 && SeqOrder.compareTerms(b, c) <= 0) {
                        assertTrue(SeqOrder.compareTerms(a, c) <= 0, a + " " + b + " " + c);
                    }
                }
            }
        }
    }

    /** A store decodes elements as they are read: a long sequence's length or fifth element reads no more than it needs. */
    @Test
    void aFunctionReadsOnlyWhatItNeeds() {
        int[] reads = {0};
        class Row extends AbstractList<Node> implements RandomAccess {
            @Override
            public Node get(int i) {
                reads[0]++;
                return NodeFactoryExtra.intToNode(i + 1);
            }

            @Override
            public int size() {
                return 100_000;
            }
        }
        Binding b = BindingFactory.binding(Var.alloc("l"), SeqTerms.view(new Row()));
        String[][] cases = {{SeqVocab.LENGTH + ">(?l)", "100000", "0"}, {SeqVocab.AT + ">(?l, 5)", "5", "1"},
            {SeqVocab.IS + ">(?l)", "true", "0"}, {SeqVocab.IN + ">(3, ?l)", "true", "3"},
            {SeqVocab.LENGTH + ">(<" + SeqVocab.SLICE + ">(?l, 2, 4))", "3", "3"}};
        for (String[] c : cases) {
            reads[0] = 0;
            NodeValue nv = ExprUtils.parse("<" + c[0]).eval(b, new org.apache.jena.sparql.function.FunctionEnvBase());
            assertEquals(c[1], nv.asUnquotedString(), c[0]);
            assertTrue(reads[0] <= Integer.parseInt(c[2]), c[0] + " read " + reads[0] + " elements");
        }
        // An UNNEST of a variable reads the variable: no BIND between, whose value Jena would hash.
        String plan = RdfArrayStores.algebra(QueryFactory.create(PREFIX
                + "SELECT * { ?s :p ?l UNNEST(?l AS ?m AT ?i) UNNEST(?m AS ?n) FILTER(?i = 1) }")).toString();
        assertFalse(plan.contains(SparqlArrayRewriter.INTERNAL), plan);
    }
}
