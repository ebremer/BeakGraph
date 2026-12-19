package com.ebremer.beakgraph.rdfarray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ebremer.beakgraph.SeqIso;
import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.Triple;
import org.apache.jena.query.Dataset;
import org.apache.jena.query.DatasetFactory;
import org.apache.jena.query.Query;
import org.apache.jena.query.QueryExecution;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFParser;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

/** CONSTRUCT and DESCRIBE over stores with sequences ({@link GraphAnswers}, STOCKJENA.md §2.7). */
@Isolated
class GraphAnswersTest {

    private static final String P = "PREFIX : <http://example/> ";
    private static final String DATA = P + """
        :x :p ( 1 undef 3 ) ; :q _:a ; :k :g1 .
        _:a :r ( :y ( 2 ) ) ; :q _:c .
        _:c :q _:a .
        :y :p ( 4 5 6 ) ; :k :g1 .
        :g { :x :in "a named graph" , ( "s" ) }
        _:bg { :x :in "a graph named by a blank node" }
        """;

    @TempDir
    static Path dir;
    private static RdfArrayStores stores;
    private static Dataset data;

    private boolean before;

    @BeforeAll
    static void open() {
        boolean was = SeqTerms.enabled();
        SeqTerms.setEnabled(true);
        stores = new RdfArrayStores(dir);
        data = DatasetFactory.wrap(stores.dataset(DATA, Lang.TRIG));
        SeqTerms.setEnabled(was);
    }

    @AfterAll
    static void close() throws Exception {
        stores.closeAll();
    }

    @BeforeEach
    void on() {
        before = SeqTerms.enabled();
        SeqTerms.setEnabled(true);
    }

    @AfterEach
    void restore() {
        SeqTerms.setEnabled(before);
    }

    private static Graph graph(String text) {
        return RDFParser.fromString(P + text, Lang.TURTLE).toGraph();
    }

    private static List<Triple> construct(String q) {
        try (QueryExecution qe = QueryExecution.dataset(data).query(P + q).build()) {
            return org.apache.jena.atlas.iterator.Iter.toList(GraphAnswers.construct(qe));
        }
    }

    private static Graph graph(List<Triple> triples) {
        Graph g = org.apache.jena.sparql.graph.GraphFactory.createDefaultGraph();
        triples.forEach(g::add);
        return g;
    }

    private static Graph describe(String text) {
        Query q = QueryFactory.create(P + text);
        try (QueryExecution qe = QueryExecution.dataset(data).query(GraphAnswers.selectOf(q)).build()) {
            return GraphAnswers.describe(data, q, qe);
        }
    }

    private static void same(String expected, Graph actual) {
        assertTrue(SeqIso.isomorphic(graph(expected), actual), () -> expected + "\n---\n" + actual);
    }

    @Test
    void constructGivesSequences() {
        same(":x :o ( 1 undef 3 ) . :y :o ( 4 5 6 )", graph(construct("CONSTRUCT { ?s :o ?v } { ?s :p ?v }")));
        same(":x :o ( 3 ( undef ) 1 ) . :y :o ( 6 ( 5 ) 4 )",
                graph(construct("CONSTRUCT { ?s :o ( ?c ( ?b ) ?a ) } { ?s :p ( ?a ?b ?c ) }")));
    }

    /** What cannot stand where the template puts it is left out, as Jena leaves it out; a GRAPH block is for quads. */
    @Test
    void constructLeavesOutWhatIsNoTriple() {
        assertEquals(List.of(), construct("CONSTRUCT { ?v :o 1 . :a ?v 1 . :a :b ?none } { :x :p ?v }"));
        same(":a :b 1", graph(construct("CONSTRUCT { :a :b 1 GRAPH :g { :a :c ( 2 ) } } {}")));
    }

    @Test
    void constructRenewsBlankNodesForEachSolution() {
        List<Triple> t = construct("CONSTRUCT { _:b :s ?s . :all :has ( _:b ) } { ?s :p ?v }");
        assertEquals(4, t.size());
        Set<Node> subjects = new HashSet<>();
        Set<Node> inside = new HashSet<>();
        for (Triple x : t) {
            if (SeqTerms.isSeq(x.getObject())) {
                inside.add(SeqTerms.elements(x.getObject()).get(0));
            } else {
                subjects.add(x.getSubject());
            }
        }
        assertEquals(2, subjects.size());
        assertEquals(subjects, inside);
    }

    @Test
    void constructOfGroups() {
        same(":g1 :o ( :g1 )", graph(construct("CONSTRUCT { ?k :o ( ?k ) } { ?s :k ?k } GROUP BY ?k HAVING (COUNT(*) = 2)")));
        same(":r :o ( 3 ( 1 ) )", graph(construct(
                "CONSTRUCT { :r :o ( ?n ( ?one ) ) } WHERE { ?s :p ?v } GROUP BY (SEQLEN(?v) AS ?n) (1 AS ?one) ORDER BY ?n LIMIT 1")));
        // A variable that is not grouped by has no value: a slot.
        same(":g1 :o ( undef )", graph(construct("CONSTRUCT { ?k :o ( ?s ) } { ?s :k ?k } GROUP BY ?k")));
        same(":r :o ( 7 )", graph(construct("CONSTRUCT { :r :o ( 7 ) } { ?s :p ?v } GROUP BY (SEQLEN(?v))")));
    }

    private static final String X = """
        :x :p ( 1 undef 3 ) ; :q _:a ; :k :g1 ; :in "a named graph" , ( "s" ) , "a graph named by a blank node" .
        _:a :r ( :y ( 2 ) ) ; :q _:c . _:c :q _:a .
        """;

    /** Blank nodes followed, round a cycle, in every graph - one named by a blank node too (BG-456). */
    @Test
    void describeReadsSequencesAndEveryGraph() {
        same(X, describe("DESCRIBE :x"));
        same(X, describe("DESCRIBE ?s { ?s :p ( 1 ... ) }"));
        same(X + ":y :p ( 4 5 6 ) ; :k :g1 .", describe("DESCRIBE ?s :y { ?s :p ( 1 ... ) }"));
        same(X, describe("DESCRIBE * { VALUES ?s { :x } }"));
    }

    /** A sequence and a literal are the subject of nothing. */
    @Test
    void describeOfASequenceIsEmpty() {
        assertTrue(describe("DESCRIBE ?v { :x :p ?v }").isEmpty());
        assertTrue(describe("DESCRIBE ?v { GRAPH :g { :x :in ?v } }").isEmpty());
        assertTrue(describe("DESCRIBE :nobody").isEmpty());
    }

    /** A program's own execDescribe uses the same description while rdf-array is on, and Jena's when it is off. */
    @Test
    void jenasDescribeIsOursWhileOn() {
        assertTrue(GraphAnswers.registered());
        try (QueryExecution qe = QueryExecution.dataset(data).query(P + "DESCRIBE :x").build()) {
            same(X, qe.execDescribe().getGraph());
        }
        SeqTerms.setEnabled(false);
        assertFalse(GraphAnswers.registered());
        assertEquals(1, org.apache.jena.sparql.core.describe.DescribeHandlerRegistry.get().newHandlerList().size());
    }

    /** Jena's own execConstruct still drops the triple: the limit that GraphAnswers.construct is for. */
    @Test
    void jenasConstructDropsSequences() {
        String q = P + "CONSTRUCT { ?s :o ?v } { ?s :p ?v }";
        try (QueryExecution qe = QueryExecution.dataset(data).query(q).build()) {
            assertNotEquals(construct(q.substring(P.length())).size(), org.apache.jena.atlas.iterator.Iter.count(qe.execConstructTriples()));
        }
    }
}
