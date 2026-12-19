package com.ebremer.beakgraph.core.lib;

import java.util.ServiceLoader;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.jena.sys.JenaSubsystemLifecycle;
import org.apache.jena.sys.JenaSystem;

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

    private static final CountDownLatch STARTED = new CountDownLatch(1);
    private static volatile Thread starter;

    @Override
    public void start() {
        starter = Thread.currentThread();
        try {
            if (RdfArraySwitch.isEnabled()) {
                com.ebremer.beakgraph.rdfarray.RdfArrayReaders.apply(true);
                com.ebremer.beakgraph.rdfarray.SparqlArray.apply(true);
                com.ebremer.beakgraph.rdfarray.RdfArrayWriters.apply(true);
            }
        } finally {
            starter = null;
            STARTED.countDown();
        }
    }

    /**
     * Starts Jena, and waits until it has started. {@code JenaSystem.init()} alone does not wait: it returns at
     * once while another thread is still starting Jena, whose registries may not be there yet. Call it with no
     * lock held. Jena's start-up may call it itself: it does not wait for itself.
     */
    public static void ensureStarted() {
        JenaSystem.init();
        if (STARTED.getCount() == 0 || starter == Thread.currentThread()
                || Thread.holdsLock(JenaSubsystemLifecycle.class) // Jena holds it while it starts its subsystems
                || ServiceLoader.load(JenaSubsystemLifecycle.class).stream().noneMatch(p -> p.type() == InitBeakGraph.class)) {
            return;
        }
        try {
            STARTED.await(60, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void stop() {}
}
