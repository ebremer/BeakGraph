package com.ebremer.beakgraph;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.DatasetGraphFactory;
import org.apache.jena.sparql.core.Quad;
import org.apache.jena.sparql.graph.GraphFactory;
import org.junit.jupiter.api.Test;

/** {@link SeqIso} must tell graphs apart as well as match them: the parity tests rest on it. */
class SeqIsoTest {

    private static final Node S = uri("s");
    private static final Node P = uri("p");
    private static final Node ONE = NodeFactory.createLiteralString("1");

    private static Node uri(String n) {
        return NodeFactory.createURI("http://ex.org/" + n);
    }

    private static Node b(String label) {
        return NodeFactory.createBlankNode(label);
    }

    private static Graph graph(Node... objects) {
        Graph g = GraphFactory.createDefaultGraph();
        for (Node o : objects) {
            g.add(S, P, o);
        }
        return g;
    }

    private static void check(boolean expected, Graph a, Graph b) {
        assertEquals(expected, SeqIso.isomorphic(a, b));
        assertEquals(expected, SeqIso.isomorphic(b, a));
        assertEquals(expected, SeqIso.isomorphic(dataset(a), dataset(b)));
    }

    private static DatasetGraph dataset(Graph g) {
        DatasetGraph d = DatasetGraphFactory.create();
        g.find().forEachRemaining(t -> d.add(Quad.create(uri("g"), t)));
        return d;
    }

    @Test
    void sequencesWithoutBlankNodesMatchByValue() {
        check(true, graph(SeqTerms.create(ONE, SeqTerms.UNDEF)), graph(SeqTerms.create(ONE, SeqTerms.UNDEF)));
        check(false, graph(SeqTerms.create(ONE, SeqTerms.UNDEF)), graph(SeqTerms.create(SeqTerms.UNDEF, ONE)));
        check(false, graph(SeqTerms.create(ONE)), graph(SeqTerms.create(SeqTerms.create(ONE))));
        check(false, graph(SeqTerms.create()), graph(SeqTerms.create(SeqTerms.UNDEF)));
        check(false, graph(SeqTerms.create(ONE)), graph(ONE));
        check(false, graph(SeqTerms.create(SeqTerms.UNDEF)), graph(SeqTerms.create(NodeFactory.createLiteralString("undef"))));
    }

    @Test
    void aBlankNodeInsideJoinsTheBijection() {
        check(true, graph(SeqTerms.create(S, b("x"))), graph(SeqTerms.create(S, b("y"))));
        check(true, graph(SeqTerms.create(b("x"), b("x"))), graph(SeqTerms.create(b("z"), b("z"))));
        check(false, graph(SeqTerms.create(b("x"), b("x"))), graph(SeqTerms.create(b("x"), b("y"))));
        check(false, graph(SeqTerms.create(b("x"), SeqTerms.UNDEF)), graph(SeqTerms.create(b("y"), ONE)));
        check(false, graph(SeqTerms.create(b("x"))), graph(SeqTerms.create(b("y"), SeqTerms.UNDEF)));
        check(false, graph(SeqTerms.create(b("x"))), graph(SeqTerms.create(SeqTerms.create(b("x")))));
        check(false, graph(SeqTerms.create(b("x"))), graph(b("x")));
    }

    /** The node inside a sequence is the node outside it. */
    @Test
    void insideAndOutsideAreOneNode() {
        Graph joined = graph(SeqTerms.create(S, b("x")));
        joined.add(b("x"), P, ONE);
        Graph renamed = graph(SeqTerms.create(S, b("y")));
        renamed.add(b("y"), P, ONE);
        Graph apart = graph(SeqTerms.create(S, b("x")));
        apart.add(b("y"), P, ONE);
        check(true, joined, renamed);
        check(false, joined, apart);
    }

    @Test
    void tripleTermsInsideKeepTheirBlankNodes() {
        Node tx = NodeFactory.createTripleTerm(b("x"), P, ONE);
        Node ty = NodeFactory.createTripleTerm(b("y"), P, ONE);
        check(true, graph(SeqTerms.create(tx, b("x"))), graph(SeqTerms.create(ty, b("y"))));
        check(false, graph(SeqTerms.create(tx, b("x"))), graph(SeqTerms.create(ty, b("x"))));
    }
}
