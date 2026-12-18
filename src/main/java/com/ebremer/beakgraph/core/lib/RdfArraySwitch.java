package com.ebremer.beakgraph.core.lib;

/**
 * Where the rdf-array switch lives on stock Jena (STOCKJENA.md §2.1, §2.8):
 * JVM-wide, off unless the system property {@value #PROPERTY} says otherwise.
 * {@link SeqTerms#enabled()} and {@link SeqTerms#setEnabled(boolean)} are its
 * public face. It depends on nothing, Jena included, so that
 * {@link InitBeakGraph}, which Jena's start-up runs, can read it without
 * starting anything else.
 */
final class RdfArraySwitch {

    /** The system property that turns rdf-array on ({@code true}) or off ({@code false}). */
    static final String PROPERTY = "jena.rdfarray";

    /** BeakGraph's default when {@value #PROPERTY} is not set: off. */
    static final boolean DEFAULT = false;

    private static volatile boolean enabled = fromProperty(System.getProperty(PROPERTY));

    private RdfArraySwitch() {}

    /**
     * The switch for a value of {@value #PROPERTY}: {@link #DEFAULT} when it is
     * not set, off for {@code false} (any case), on otherwise - as the Jena
     * fork's switch and BeakGraph's default on it answered together.
     */
    static boolean fromProperty(String value) {
        return value == null ? DEFAULT : !"false".equalsIgnoreCase(value);
    }

    static boolean isEnabled() {
        return enabled;
    }

    static void setEnabled(boolean on) {
        enabled = on;
    }
}
