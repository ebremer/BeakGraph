package com.ebremer.beakgraph.rdfarray;

/**
 * The IRIs a SPARQL-array query is rewritten to ({@link SparqlArrayRewriter}, STOCKJENA.md §2.3): two
 * property functions, the functions, and the words that spell a sequence pattern to the first of them.
 */
public final class SeqVocab {

    public static final String NS = "urn:x-beakgraph:seq:";

    /** {@code ?seq bg:match ( bg:sequence ... )}: the sequence matches the pattern its arguments spell ({@link SequencePatterns}). */
    public static final String MATCH = NS + "match";
    /** {@code ?seq bg:members ( ?member ?position )}: UNNEST. */
    public static final String MEMBERS = NS + "members";

    // Functions (SeqFunctions).
    public static final String MAKE = NS + "make";
    public static final String LENGTH = NS + "length";
    public static final String IS = NS + "is";
    public static final String AT = NS + "at";
    public static final String SLICE = NS + "slice";
    public static final String IN = NS + "in";
    public static final String NOT_IN = NS + "notin";

    // The words of a pattern: each says what the next argument is, or stands for an element itself.
    static final String SEQUENCE = NS + "sequence";
    static final String VARIABLE = NS + "variable";
    static final String VALUE = NS + "value";
    static final String UNDEF = NS + "undef";
    static final String GAP = NS + "gap";
    static final String RUN = NS + "run";
    static final String OPEN = NS + "open";
    static final String CLOSE = NS + "close";
    static final String TRIPLE = NS + "triple";
    /** A slice's end that is not written: {@code s[m...]}, {@code s[...n]}. */
    static final String END = NS + "end";

    private SeqVocab() {}
}
