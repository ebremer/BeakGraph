package com.ebremer.beakgraph.core.lib;

import org.apache.jena.sys.JenaSubsystemLifecycle;

/**
 * BeakGraph's step in Jena's start-up ({@code JenaSystem.init()}, through
 * {@code META-INF/services/org.apache.jena.sys.JenaSubsystemLifecycle}).
 *
 * <p>On stock Jena (STOCKJENA.md §2.8) this is where BeakGraph registers its
 * own readers, functions, property functions and writers when rdf-array is
 * on, and nothing when it is off. The readers
 * ({@link com.ebremer.beakgraph.rdfarray.RdfArrayReaders}), SPARQL-array
 * ({@link com.ebremer.beakgraph.rdfarray.SparqlArray}) and the writers
 * ({@link com.ebremer.beakgraph.rdfarray.RdfArrayWriters}) are registered here. Jena runs it after its own subsystems (RIOT's
 * registries among them) and before it makes any parser or writer, because
 * Jena's entry classes start the system in their static initializers.
 *
 * <p>The switch's default needs no step here: {@link RdfArraySwitch} reads the
 * system property {@code jena.rdfarray} itself, off when it is not set. On the
 * Jena fork this class set the fork's switch, which was on by default.
 */
public final class InitBeakGraph implements JenaSubsystemLifecycle {

    /** BeakGraph's default for rdf-array when the system property {@code jena.rdfarray} is not set: off. */
    public static final boolean RDF_ARRAY_DEFAULT = RdfArraySwitch.DEFAULT;

    @Override
    public void start() {
        if (RdfArraySwitch.isEnabled()) {
            com.ebremer.beakgraph.rdfarray.RdfArrayReaders.apply(true);
            com.ebremer.beakgraph.rdfarray.SparqlArray.apply(true);
            com.ebremer.beakgraph.rdfarray.RdfArrayWriters.apply(true);
        }
    }

    @Override
    public void stop() {}
}
