package com.ebremer.beakgraph.core.lib;

import java.util.Optional;
import org.apache.jena.graph.Node_Ext;
import org.apache.jena.shared.PrefixMapping;
import org.apache.jena.sparql.core.Var;

/**
 * A gap of an RDF-array sequence pattern: {@code ...}, or the named gap
 * {@code ...?rest} that binds the elements it spans. It stands only inside a
 * sequence pattern, which no store holds and only matching answers. The Jena
 * fork's {@code Node_SeqGap}, which was a {@link Node_Ext} already, moved here
 * (STOCKJENA.md §2.1). Not concrete.
 */
final class GapNode extends Node_Ext<Optional<Var>> {

    private static final GapNode ANON = new GapNode(Optional.empty());

    /** The anonymous gap {@code ...}. */
    static GapNode create() {
        return ANON;
    }

    /** The named gap {@code ...?var}; the anonymous one for null. */
    static GapNode create(Var var) {
        return var == null ? ANON : new GapNode(Optional.of(var));
    }

    private GapNode(Optional<Var> var) {
        super(var);
    }

    /** The variable of a named gap; null for the anonymous one. */
    Var getVar() {
        return get().orElse(null);
    }

    boolean isNamed() {
        return get().isPresent();
    }

    @Override
    public String toString(PrefixMapping pm) {
        return toString();
    }

    @Override
    public String toString() {
        return isNamed() ? "..." + getVar().toString() : "...";
    }
}
