package com.ebremer.beakgraph.core.lib;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.graph.Node_Ext;
import org.apache.jena.sparql.core.Var;
import org.junit.jupiter.api.Test;

/**
 * The sequence, slot and gap terms on stock Jena's {@code Node_Ext}
 * (STOCKJENA.md §2.1): they must behave as the Jena fork's {@code Node_Seq},
 * {@code Node_Undef} and {@code Node_SeqGap} did, hash constants included.
 */
class SeqTermsTest {

    private static final Node A = NodeFactory.createURI("http://ex.org/a");
    private static final Node B = NodeFactory.createURI("http://ex.org/b");
    private static final Node ONE = NodeFactory.createLiteralDT("1", org.apache.jena.datatypes.xsd.XSDDatatype.XSDinteger);
    private static final Node BNODE = NodeFactory.createBlankNode("b0");

    @Test
    void aSequenceIsATermThatComparesByValue() {
        Node s = SeqTerms.create(List.of(A, ONE, SeqTerms.create(B)));
        assertTrue(SeqTerms.isSeq(s));
        assertFalse(SeqTerms.isUndef(s));
        assertEquals(s, SeqTerms.create(A, ONE, SeqTerms.create(B)));
        assertEquals(s.hashCode(), SeqTerms.create(A, ONE, SeqTerms.create(B)).hashCode());
        assertNotEquals(s, SeqTerms.create(A, ONE, SeqTerms.create(A)));
        assertNotEquals(s, SeqTerms.create(A, ONE));
        assertEquals(List.of(A, ONE, SeqTerms.create(B)), SeqTerms.elements(s));
        assertFalse(s.isURI() || s.isBlank() || s.isLiteral() || s.isTripleTerm() || s.isVariable());
    }

    @Test
    void hashesAsTheForksSequenceDid() {
        assertEquals(24 + List.of(A, B).hashCode(), SeqTerms.create(A, B).hashCode());
        assertEquals(24 + List.of().hashCode(), SeqTerms.create().hashCode());
        assertEquals(23, SeqTerms.UNDEF.hashCode());
    }

    @Test
    void createCopiesAndTheElementsAreUnmodifiable() {
        List<Node> src = new ArrayList<>(List.of(A, B));
        Node s = SeqTerms.create(src);
        src.set(0, B);
        assertEquals(List.of(A, B), SeqTerms.elements(s));
        assertThrows(UnsupportedOperationException.class, () -> SeqTerms.elements(s).set(0, B));
        assertThrows(NullPointerException.class, () -> SeqTerms.create(java.util.Arrays.asList(A, null)));
    }

    @Test
    void aViewIsTheListItWasGivenAndConcrete() {
        List<Node> row = List.of(A, SeqTerms.UNDEF, ONE);
        Node v = SeqTerms.view(row);
        assertSame(row, SeqTerms.elements(v));
        assertTrue(v.isConcrete());
        assertEquals(SeqTerms.create(new ArrayList<>(row)), v, "a lazy row equals its copy");
        assertEquals(SeqTerms.create(new ArrayList<>(row)).hashCode(), v.hashCode());
        assertThrows(IllegalArgumentException.class, () -> SeqTerms.view(new LinkedList<>(row)));
    }

    @Test
    void concreteUnlessAVariableOrAGapIsInside() {
        assertTrue(SeqTerms.create(A, SeqTerms.UNDEF, BNODE).isConcrete());
        assertTrue(SeqTerms.create().isConcrete());
        assertFalse(SeqTerms.create(A, Var.alloc("x")).isConcrete());
        assertFalse(SeqTerms.create(A, SeqTerms.create(Var.alloc("x"))).isConcrete());
        assertFalse(SeqTerms.create(A, SeqTerms.gap()).isConcrete());
        assertTrue(SeqTerms.isPattern(SeqTerms.create(A, SeqTerms.gap())));
        assertFalse(SeqTerms.isPattern(SeqTerms.create(A, SeqTerms.UNDEF)));
    }

    @Test
    void theSlotIsOneNodeEqualOnlyToItself() {
        Node u = SeqTerms.UNDEF;
        assertTrue(SeqTerms.isUndef(u));
        assertFalse(SeqTerms.isSeq(u));
        assertTrue(u.isConcrete());
        assertEquals("undef", u.toString());
        assertNotEquals(u, NodeFactory.createLiteralString("undef"));
        assertFalse(SeqTerms.isUndef(NodeFactory.createLiteralString("undef")));
    }

    @Test
    void notEqualToAnotherExtensionNodeOverTheSameList() {
        List<Node> elements = List.of(A, B);
        Node other = new Node_Ext<List<Node>>(elements) {
            @Override public String toString() { return "other"; }
            @Override public String toString(org.apache.jena.shared.PrefixMapping pm) { return "other"; }
        };
        assertNotEquals(SeqTerms.create(elements), other);
    }

    @Test
    void spelledAsTurtleSpellsIt() {
        assertEquals("()", SeqTerms.create().toString());
        assertEquals("( " + A + " undef () )", SeqTerms.create(A, SeqTerms.UNDEF, SeqTerms.create()).toString());
    }

    @Test
    void gaps() {
        assertSame(SeqTerms.gap(), SeqTerms.gap());
        assertSame(SeqTerms.gap(), SeqTerms.gap(null));
        assertTrue(SeqTerms.isGap(SeqTerms.gap()));
        assertNull(SeqTerms.gapVar(SeqTerms.gap()));
        Var rest = Var.alloc("rest");
        assertEquals(rest, SeqTerms.gapVar(SeqTerms.gap(rest)));
        assertEquals(SeqTerms.gap(rest), SeqTerms.gap(Var.alloc("rest")));
        assertEquals("...", SeqTerms.gap().toString());
        assertEquals("...?rest", SeqTerms.gap(rest).toString());
        assertFalse(SeqTerms.gap().isConcrete());
        assertFalse(SeqTerms.isSeq(SeqTerms.gap()) || SeqTerms.isUndef(SeqTerms.gap()));
    }

    @Test
    void elementsOfANonSequenceIsRefused() {
        assertThrows(UnsupportedOperationException.class, () -> SeqTerms.elements(A));
        assertFalse(SeqTerms.isSeq(null));
        assertFalse(SeqTerms.isUndef(null));
    }
}
