package com.ebremer.beakgraph.core.lib;

import java.util.List;
import java.util.Objects;
import java.util.RandomAccess;
import java.util.StringJoiner;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.Node_Ext;
import org.apache.jena.shared.PrefixMapping;

/**
 * An RDF-array sequence {@code ( e1 e2 ... )} on stock Jena's {@link Node_Ext}
 * (STOCKJENA.md §2.1). It behaves as the Jena fork's {@code Node_Seq} did: it
 * equals another sequence with equal elements, hashes as the fork's did, is
 * concrete when every element is (a view always is), and spells itself as
 * Turtle does. {@link SeqTerms} makes it and is the only class that names it.
 */
final class SeqNode extends Node_Ext<List<Node>> {

    /** The fork's {@code Node.hashNodeSeq}: kept so that hash order, and anything that follows it, stays as it was. */
    private static final int HASH = 24;

    private final boolean view;

    private SeqNode(List<Node> elements, boolean view) {
        super(elements);
        this.view = view;
    }

    /** The sequence of {@code elements}, copied (unmodifiable, no nulls). */
    static SeqNode copyOf(List<Node> elements) {
        Objects.requireNonNull(elements, "elements");
        return new SeqNode(List.copyOf(elements), false);
    }

    /**
     * The sequence over {@code elements} as given, not copied: a reader's lazy
     * row. The list must be immutable and {@link RandomAccess}; it holds
     * terms and slots only, so the sequence is concrete without reading it.
     */
    static SeqNode view(List<Node> elements) {
        if (!(elements instanceof RandomAccess)) {
            throw new IllegalArgumentException("A sequence view needs a RandomAccess list");
        }
        return new SeqNode(elements, true);
    }

    /** The elements, in order; a slot is {@link UndefNode#INSTANCE}. */
    List<Node> elements() {
        return get();
    }

    @Override
    public boolean isConcrete() {
        if (view) {
            return true;
        }
        for (Node n : get()) {
            if (!n.isConcrete()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public int hashCode() {
        return HASH + get().hashCode();
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        return obj instanceof SeqNode other && get().equals(other.get());
    }

    @Override
    public String toString(PrefixMapping pm) {
        if (get().isEmpty()) {
            return "()";
        }
        StringJoiner sj = new StringJoiner(" ", "( ", " )");
        for (Node n : get()) {
            sj.add(n.toString(pm));
        }
        return sj.toString();
    }

    @Override
    public String toString() {
        if (get().isEmpty()) {
            return "()";
        }
        StringJoiner sj = new StringJoiner(" ", "( ", " )");
        for (Node n : get()) {
            sj.add(n.toString());
        }
        return sj.toString();
    }
}
