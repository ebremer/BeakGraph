package com.ebremer.beakgraph.core.lib;

import org.apache.jena.sys.JenaSubsystemLifecycle;
import org.apache.jena.system.RDFArray;

/**
 * BeakGraph's step in Jena's start-up ({@code JenaSystem.init()}, through
 * {@code META-INF/services/org.apache.jena.sys.JenaSubsystemLifecycle}): it
 * turns rdf-array off, BeakGraph's default, unless the system property
 * {@value org.apache.jena.system.RDFArray#PROPERTY} says otherwise.
 *
 * <p>The switch is the Jena fork's, which is on by default because rdf-array
 * is what the fork is for. Jena runs this before it makes any parser or writer
 * (its entry classes start the system in their static initializers), so with
 * BeakGraph on the class path, Turtle, TriG and SPARQL read collections as
 * {@code rdf:first}/{@code rdf:rest} lists and stores are format v6, unless a
 * program or the command line turns rdf-array on: {@code -rdfarray true},
 * {@code -Djena.rdfarray=true} or {@link SeqTerms#setEnabled(boolean)}.
 * {@link SeqTerms} starts Jena before it reads or sets the switch, so this
 * default never overrides a setting made through it.
 *
 * <p>This class and {@link SeqTerms} are the only ones that name the fork's
 * API (STOCKJENA.md, step 1). This one sets the fork's switch itself rather
 * than through {@link SeqTerms}: Jena's start-up runs it, and {@link SeqTerms}
 * starts Jena as it initializes, so a thread that first touched {@link SeqTerms}
 * while another was starting Jena would wait on that thread, which would wait
 * here for {@link SeqTerms}: a deadlock.
 */
public final class InitBeakGraph implements JenaSubsystemLifecycle {

    /** BeakGraph's default for rdf-array when {@value org.apache.jena.system.RDFArray#PROPERTY} is not set: off. */
    public static final boolean RDF_ARRAY_DEFAULT = false;

    @Override
    public void start() {
        applyDefault(System.getProperty(RDFArray.PROPERTY));
    }

    /**
     * Sets the switch to {@link #RDF_ARRAY_DEFAULT} when {@code property}, the
     * value of {@value org.apache.jena.system.RDFArray#PROPERTY}, is not set;
     * a set property has already decided it (in {@link RDFArray}).
     */
    static void applyDefault(String property) {
        if (property == null) {
            RDFArray.setEnabled(RDF_ARRAY_DEFAULT);
        }
    }

    @Override
    public void stop() {}
}
