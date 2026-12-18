package com.ebremer.beakgraph.core.lib;

import org.apache.jena.graph.Node_Ext;
import org.apache.jena.shared.PrefixMapping;

/**
 * The empty slot of an RDF-array sequence, {@code undef}, on stock Jena's
 * {@link Node_Ext} (STOCKJENA.md §2.1). There is one: a slot needs a node of
 * its own so that a sequence's {@code List<Node>} can hold it. It is not an
 * RDF term; it stands only as an element of a sequence. It behaves as the Jena
 * fork's {@code Node_Undef} did.
 */
final class UndefNode extends Node_Ext<String> {

    /** The fork's {@code Node.hashNodeUndef}. */
    private static final int HASH = 23;

    static final UndefNode INSTANCE = new UndefNode();

    private UndefNode() {
        super("undef");
    }

    @Override
    public boolean isConcrete() {
        return true;
    }

    @Override
    public int hashCode() {
        return HASH;
    }

    @Override
    public boolean equals(Object other) {
        return this == other;
    }

    @Override
    public String toString(PrefixMapping pm) {
        return toString();
    }

    @Override
    public String toString() {
        return "undef";
    }
}
