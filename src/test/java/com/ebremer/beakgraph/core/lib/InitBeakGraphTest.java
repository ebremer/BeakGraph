package com.ebremer.beakgraph.core.lib;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ebremer.beakgraph.BG;
import com.ebremer.beakgraph.core.BeakGraph;
import com.ebremer.beakgraph.hdf5.readers.HDF5Reader;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;
import java.util.concurrent.TimeUnit;
import org.apache.jena.sys.JenaSubsystemLifecycle;
import org.apache.jena.vocabulary.RDF;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

/**
 * rdf-array is off by default in BeakGraph: {@link RdfArraySwitch} reads the system
 * property jena.rdfarray, off when it is not set, and Jena's start-up finds
 * {@link InitBeakGraph}. The test suite itself runs with jena.rdfarray=true (pom.xml),
 * so the default is checked here directly and in a fresh JVM without the property.
 */
@Isolated
class InitBeakGraphTest {

    @TempDir
    Path dir;

    @Test
    void jenaFindsTheStartUpStep() {
        assertTrue(ServiceLoader.load(JenaSubsystemLifecycle.class).stream()
                .anyMatch(p -> p.type() == InitBeakGraph.class),
                "META-INF/services/org.apache.jena.sys.JenaSubsystemLifecycle names InitBeakGraph");
    }

    @Test
    void theDefaultIsOffUnlessThePropertyIsSet() {
        assertFalse(RdfArraySwitch.fromProperty(null), "no property: BeakGraph's default, off");
        assertFalse(InitBeakGraph.RDF_ARRAY_DEFAULT);
        assertTrue(RdfArraySwitch.fromProperty("true"));
        assertTrue(RdfArraySwitch.fromProperty(""), "set, and not false: on, as the fork's switch read it");
        assertFalse(RdfArraySwitch.fromProperty("false"));
        assertFalse(RdfArraySwitch.fromProperty("FALSE"));
    }

    @Test
    void theSwitchIsSetThroughSeqTerms() {
        boolean before = SeqTerms.enabled();
        try {
            SeqTerms.setEnabled(true);
            assertTrue(RdfArraySwitch.isEnabled());
            SeqTerms.setEnabled(false);
            assertFalse(SeqTerms.enabled());
        } finally {
            SeqTerms.setEnabled(before);
        }
    }

    /** The command line in a JVM of its own, without jena.rdfarray: Turtle lists, format v6. */
    @Test
    void aFreshCommandLineHasRdfArrayOff() throws Exception {
        try (BeakGraph bg = BG.getBeakGraph(convertInAFreshJvm())) {
            assertEquals(6, ((HDF5Reader) bg.getReader()).getFormatVersion());
            var dsg = bg.getDataset().asDatasetGraph();
            assertTrue(dsg.stream().noneMatch(q -> SeqTerms.isSeq(q.getObject())));
            assertEquals(2, dsg.stream().filter(q -> q.getPredicate().equals(RDF.Nodes.first)).count());
        }
    }

    /** With the property alone, Jena's start-up registers BeakGraph's readers: one sequence, format v7. */
    @Test
    void thePropertyAloneTurnsTheReadersOn() throws Exception {
        try (BeakGraph bg = BG.getBeakGraph(convertInAFreshJvm("-Djena.rdfarray=true"))) {
            assertEquals(7, ((HDF5Reader) bg.getReader()).getFormatVersion());
            var dsg = bg.getDataset().asDatasetGraph();
            assertEquals(1, dsg.stream().filter(q -> SeqTerms.isSeq(q.getObject())).count());
            assertTrue(dsg.stream().noneMatch(q -> q.getPredicate().equals(RDF.Nodes.first)));
        }
    }

    /** Converts a Turtle list with the command line, in a JVM of its own with {@code jvmArgs}. */
    private File convertInAFreshJvm(String... jvmArgs) throws Exception {
        Path src = dir.resolve("src");
        Files.createDirectories(src);
        Files.writeString(src.resolve("a.ttl"), "@prefix : <http://ex.org/> .\n:a :list ( 1 2 ) .\n");
        Path out = dir.resolve("out");

        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.addAll(List.of(jvmArgs));
        command.addAll(List.of("--enable-native-access=ALL-UNNAMED", "--sun-misc-unsafe-memory-access=allow",
                "-cp", System.getProperty("java.class.path"),
                "com.ebremer.beakgraph.cmdline.BeakGraphCLI", "-src", src.toString(), "-dest", out.toString()));
        Process jvm = new ProcessBuilder(command)
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .start();
        assertTrue(jvm.waitFor(180, TimeUnit.SECONDS), "the conversion ends");
        assertEquals(0, jvm.exitValue());
        return out.resolve("a.h5").toFile();
    }
}
