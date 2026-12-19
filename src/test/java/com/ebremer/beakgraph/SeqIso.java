package com.ebremer.beakgraph;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.util.ArrayList;
import java.util.List;
import org.apache.jena.datatypes.BaseDatatype;
import org.apache.jena.datatypes.RDFDatatype;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.graph.Triple;
import org.apache.jena.query.ResultSet;
import org.apache.jena.query.ResultSetFactory;
import org.apache.jena.query.ResultSetRewindable;
import org.apache.jena.riot.out.NodeFmtLib;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.DatasetGraphFactory;
import org.apache.jena.sparql.core.Quad;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.engine.binding.BindingBuilder;
import org.apache.jena.sparql.exec.RowSet;
import org.apache.jena.sparql.exec.RowSetStream;
import org.apache.jena.sparql.graph.GraphFactory;
import org.apache.jena.sparql.util.IsoMatcher;

/**
 * Isomorphism of graphs and datasets whose terms may be RDF-array sequences. Stock Jena's
 * {@link IsoMatcher} takes a sequence for a ground term, so a blank node inside one never joins
 * the bijection (STOCKJENA.md §3); it does look inside triple terms. Each sequence that holds a
 * blank node is therefore compared as nested triple terms, {@code <<( e1 cons <<( e2 cons nil )>> )>>},
 * and any other as a literal that spells it. Both are one to one, so the answer is the one
 * {@link IsoMatcher} would give if it knew sequences.
 */
public final class SeqIso {

    private static final RDFDatatype SEQUENCE = new BaseDatatype("urn:x-beakgraph-test:sequence");
    private static final Node CONS = NodeFactory.createURI("urn:x-beakgraph-test:cons");
    private static final Node NIL = NodeFactory.createURI("urn:x-beakgraph-test:nil");
    private static final Node SLOT = NodeFactory.createURI("urn:x-beakgraph-test:undef");

    private SeqIso() {}

    public static boolean isomorphic(Graph a, Graph b) {
        return IsoMatcher.isomorphic(encode(a), encode(b));
    }

    public static boolean isomorphic(DatasetGraph a, DatasetGraph b) {
        return IsoMatcher.isomorphic(encode(a), encode(b));
    }

    private static Graph encode(Graph g) {
        Graph out = GraphFactory.createDefaultGraph();
        g.find().forEachRemaining(t ->
                out.add(Triple.create(encode(t.getSubject()), t.getPredicate(), encode(t.getObject()))));
        return out;
    }

    private static DatasetGraph encode(DatasetGraph d) {
        DatasetGraph out = DatasetGraphFactory.create();
        d.find().forEachRemaining(q ->
                out.add(Quad.create(q.getGraph(), encode(q.getSubject()), q.getPredicate(), encode(q.getObject()))));
        return out;
    }

    private static Node encode(Node n) {
        if (SeqTerms.isUndef(n)) {
            return SLOT;
        }
        if (n.isTripleTerm()) {
            Triple t = n.getTriple();
            return NodeFactory.createTripleTerm(encode(t.getSubject()), t.getPredicate(), encode(t.getObject()));
        }
        if (!SeqTerms.isSeq(n)) {
            return n;
        }
        if (!holdsBlank(n)) {
            return NodeFactory.createLiteralDT(spell(n), SEQUENCE);
        }
        List<Node> elements = SeqTerms.elements(n);
        Node tail = NIL;
        for (int i = elements.size() - 1; i >= 0; i--) {
            tail = NodeFactory.createTripleTerm(encode(elements.get(i)), CONS, tail);
        }
        return tail;
    }

    private static boolean holdsBlank(Node n) {
        if (SeqTerms.isSeq(n)) {
            return SeqTerms.elements(n).stream().anyMatch(SeqIso::holdsBlank);
        }
        if (n.isTripleTerm()) {
            return holdsBlank(n.getTriple().getSubject()) || holdsBlank(n.getTriple().getObject());
        }
        return n.isBlank();
    }

    /**
     * {@code rs} with its sequences encoded, for Jena's {@code ResultsCompare}: comparing in order, stock Jena
     * takes no two sequences for equal ({@code BNodeIso}).
     */
    public static ResultSetRewindable results(ResultSet rs) {
        RowSet rows = RowSet.adapt(rs);
        List<Binding> out = new ArrayList<>();
        while (rows.hasNext()) {
            Binding b = rows.next();
            BindingBuilder bb = Binding.builder();
            b.forEach((v, n) -> bb.add(v, encode(n)));
            out.add(bb.build());
        }
        return ResultSetFactory.makeRewindable(ResultSet.adapt(RowSetStream.create(rows.getResultVars(), out.iterator())));
    }

    private static String spell(Node n) {
        if (SeqTerms.isUndef(n)) {
            return "undef";
        }
        if (!SeqTerms.isSeq(n)) {
            return NodeFmtLib.strNT(n);
        }
        StringBuilder sb = new StringBuilder("(");
        for (Node e : SeqTerms.elements(n)) {
            sb.append(' ').append(spell(e));
        }
        return sb.append(" )").toString();
    }
}
