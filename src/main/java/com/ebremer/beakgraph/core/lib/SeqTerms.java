package com.ebremer.beakgraph.core.lib;

import java.util.Arrays;
import java.util.List;
import java.util.RandomAccess;
import org.apache.jena.graph.Node;

/**
 * BeakGraph's one door to RDF-array sequences ({@code ( e1 e2 ... )}) and
 * their empty slots ({@code undef}). On stock Jena the terms are BeakGraph's
 * own, {@link SeqNode} and {@link UndefNode} on Jena's {@code Node_Ext}
 * (STOCKJENA.md §2.1), as they were the Jena fork's {@code Node_Seq} and
 * {@code Node_Undef} (RDFARRY.md §3.1). Everything else in BeakGraph asks this
 * class: the terms, the gaps of a sequence pattern ({@link #gap()}),
 * SPARQL-array's {@code UNNEST} ({@link #unnestExprs}) and the switch
 * ({@link #enabled()}).
 *
 * <p>A sequence is an RDF term: it may stand as an object, or as an element of
 * a sequence, and nowhere else (rdf-array's data model of 2026-11-03;
 * SPECIFICATIONS.md §9.5). A slot is not a term: it stands only as an element,
 * and counts toward the length.
 */
public final class SeqTerms {

    /**
     * The deepest nesting of sequences a store accepts (SPECIFICATIONS.md
     * §9.5): 1,000 levels. Ingest, extract, compare and verify recurse through
     * nested sequences, and a bound turns a stack overflow deep in a parallel
     * build into a plain refusal at ingest.
     */
    public static final int MAX_DEPTH = 1000;

    /** The one empty slot. */
    public static final Node UNDEF = UndefNode.INSTANCE;

    private SeqTerms() {}

    /**
     * Whether rdf-array is on: whether Turtle, N3, TriG, N-Triples and N-Quads
     * read {@code ( ... )} as a sequence, SPARQL reads SPARQL-array, and a store
     * may hold sequences. It is off by default: those languages and SPARQL are
     * read by stock Jena, so a
     * collection is an {@code rdf:first}/{@code rdf:rest} list, a build refuses
     * a sequence term, and every engine stamps its store format v6
     * (SPECIFICATIONS.md §4.1). {@code -rdfarray true}, the system property
     * {@code jena.rdfarray=true} or {@link #setEnabled(boolean)} turns it on.
     * The switch is BeakGraph's ({@link RdfArraySwitch}) and JVM-wide; on, it
     * registers BeakGraph's readers, its SPARQL-array and its writers with Jena
     * ({@link com.ebremer.beakgraph.rdfarray.RdfArrayReaders},
     * {@link com.ebremer.beakgraph.rdfarray.SparqlArray},
     * {@link com.ebremer.beakgraph.rdfarray.RdfArrayWriters}, STOCKJENA.md §2.8).
     */
    public static boolean enabled() {
        return RdfArraySwitch.isEnabled();
    }

    /**
     * Turns rdf-array on or off (see {@link #enabled()}): registers BeakGraph's
     * readers, writers and SPARQL parser, or puts back the ones they replaced. A
     * parse already under way keeps the reader it started with.
     */
    public static void setEnabled(boolean on) {
        // First, and with no lock held: Jena's start-up registers the same things (InitBeakGraph).
        org.apache.jena.sys.JenaSystem.init();
        RdfArraySwitch.setEnabled(on);
        com.ebremer.beakgraph.rdfarray.RdfArrayReaders.apply(on);
        com.ebremer.beakgraph.rdfarray.SparqlArray.apply(on);
        com.ebremer.beakgraph.rdfarray.RdfArrayWriters.apply(on);
    }

    /** Whether {@code n} is a sequence. */
    public static boolean isSeq(Node n) {
        return n instanceof SeqNode;
    }

    /** Whether {@code n} is the empty slot. */
    public static boolean isUndef(Node n) {
        return n == UNDEF;
    }

    /** Whether {@code n} is a gap of a sequence pattern: {@code ...} or the named gap {@code ...?rest}. */
    public static boolean isGap(Node n) {
        return n instanceof GapNode;
    }

    /** The variable of the named gap {@code ...?rest}; null for the anonymous gap {@code ...}. */
    public static org.apache.jena.sparql.core.Var gapVar(Node gap) {
        return ((GapNode) gap).getVar();
    }

    /** The anonymous gap {@code ...} of a sequence pattern. */
    public static Node gap() {
        return GapNode.create();
    }

    /** The named gap {@code ...?rest} of a sequence pattern, binding {@code var}. */
    public static Node gap(org.apache.jena.sparql.core.Var var) {
        return GapNode.create(var);
    }

    /**
     * Gives {@code action} the expression of each {@code UNNEST(e AS ?x AT ?i)}
     * in {@code op}, for a walker that sees only stock SPARQL's operators. On
     * stock Jena there is no UNNEST operator to give: SPARQL-array's
     * {@code UNNEST} is rewritten into {@code BIND} and {@code LATERAL}
     * (STOCKJENA.md §2.3), whose expressions such a walker sees already.
     */
    public static void unnestExprs(org.apache.jena.sparql.algebra.Op op,
                                   java.util.function.Consumer<org.apache.jena.sparql.expr.Expr> action) {
        // Nothing: see above.
    }

    /**
     * The elements of sequence {@code seq}, in order; a slot is {@link #UNDEF}.
     * Unmodifiable. {@code UnsupportedOperationException} if {@code seq} is no
     * sequence.
     */
    public static List<Node> elements(Node seq) {
        if (seq instanceof SeqNode s) {
            return s.elements();
        }
        throw new UnsupportedOperationException("this (" + (seq == null ? null : seq.getClass()) + ") is not a sequence node");
    }

    /** The sequence of {@code elements} (copied). */
    public static Node create(List<Node> elements) {
        return SeqNode.copyOf(elements);
    }

    /** The sequence of {@code elements}, in order; none gives the empty sequence {@code ()}. */
    public static Node create(Node... elements) {
        return SeqNode.copyOf(Arrays.asList(elements));
    }

    /**
     * The sequence over {@code elements} as given, not copied: a list that
     * reads its elements when asked (a reader's lazy row, SPECIFICATIONS.md
     * §7.7). The list must be immutable and {@link RandomAccess}.
     */
    public static Node view(List<Node> elements) {
        return SeqNode.view(elements);
    }

    /** Receives each element of a sequence, all nesting depths, by kind (see {@link #walk}). */
    public interface ElementVisitor {
        /** A literal element. */
        void literal(Node n);

        /** An IRI or blank node element: an entity. */
        void entity(Node n);

        /** A triple-term element; its own components are the visitor's to register. */
        void tripleTerm(Node n);

        /**
         * A NESTED sequence: a term of its own. Answers whether to walk into it,
         * which a visitor declines for one it has registered already.
         */
        boolean nestedSequence(Node n);
    }

    /**
     * THE walk every ingest registers a sequence's elements with (each engine
     * mirrored the triple-term walk once, and they drifted): every element, in
     * order, at every depth, by kind, with the §9.5 guards - a slot is no
     * term and is skipped, and an element of any other kind, or nesting past
     * {@link #MAX_DEPTH}, is refused loudly. {@code seq} itself is not
     * delivered: the caller holds it. With rdf-array off ({@link #enabled()})
     * the sequence itself is refused: such a store is stamped v6, which holds
     * none.
     */
    public static void walk(Node seq, ElementVisitor visitor) {
        if (!enabled()) {
            String s = seq.toString();
            throw new IllegalArgumentException("Unsupported with rdf-array off (the default; -rdfarray true turns it on): "
                    + "an RDF-array sequence, "
                    + (s.length() > 200 ? s.substring(0, 200) + " ..." : s));
        }
        walk(seq, visitor, 0);
    }

    private static void walk(Node seq, ElementVisitor visitor, int depth) {
        CompoundTerms.requireDepth(seq, depth);
        for (Node e : elements(seq)) {
            if (isUndef(e)) {
                continue;
            }
            if (e.isLiteral()) {
                visitor.literal(e);
            } else if (e.isBlank() || e.isURI()) {
                visitor.entity(e);
            } else if (e.isTripleTerm()) {
                visitor.tripleTerm(e);
            } else if (isSeq(e)) {
                if (visitor.nestedSequence(e)) {
                    walk(e, visitor, depth + 1);
                }
            } else {
                throw new IllegalStateException("Unexpected sequence element node type: " + e + " in " + seq);
            }
        }
    }

    /**
     * The clause a position guard adds to its refusal when the refused node is
     * a sequence or a slot: where each may stand (SPECIFICATIONS.md §9.5).
     * Empty for any other node.
     */
    public static String positionNote(Node n) {
        if (isSeq(n)) {
            return "; an RDF-array sequence may stand only as an object or as an element of a sequence";
        }
        if (isUndef(n)) {
            return "; undef may stand only as an element of a sequence";
        }
        return "";
    }

    /**
     * Whether {@code n} is a sequence PATTERN, or holds one at any depth: a
     * sequence with a variable, a gap or a nested pattern inside, which no
     * store holds and which only matching answers. A concrete sequence (slots
     * included) is a term like any other, and is not one.
     */
    public static boolean isPattern(Node n) {
        return n != null && !n.isConcrete() && holdsSequence(n);
    }

    /** Whether a position of {@code t} is a sequence pattern ({@link #isPattern}). */
    public static boolean holdsPattern(org.apache.jena.graph.Triple t) {
        return isPattern(t.getSubject()) || isPattern(t.getPredicate()) || isPattern(t.getObject());
    }

    /** Whether a triple of {@code bgp} holds a sequence pattern ({@link #isPattern}). */
    public static boolean holdsPattern(Iterable<org.apache.jena.graph.Triple> bgp) {
        for (org.apache.jena.graph.Triple t : bgp) {
            if (holdsPattern(t)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code n} is a sequence or holds one at any depth: a sequence
     * element of a sequence, or a component of a triple term.
     */
    public static boolean holdsSequence(Node n) {
        if (n == null) {
            return false;
        }
        if (isSeq(n)) {
            return true;
        }
        if (n.isTripleTerm()) {
            org.apache.jena.graph.Triple t = n.getTriple();
            return holdsSequence(t.getSubject()) || holdsSequence(t.getPredicate()) || holdsSequence(t.getObject());
        }
        return false;
    }
}
