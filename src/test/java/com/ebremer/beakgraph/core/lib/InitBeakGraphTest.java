package com.ebremer.beakgraph.core.lib;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ebremer.beakgraph.BG;
import com.ebremer.beakgraph.core.BeakGraph;
import com.ebremer.beakgraph.hdf5.readers.HDF5Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;
import java.util.concurrent.TimeUnit;
import org.apache.jena.sys.JenaSubsystemLifecycle;
import org.apache.jena.system.RDFArray;
import org.apache.jena.vocabulary.RDF;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

/**
 * rdf-array is off by default in BeakGraph: {@link InitBeakGraph}, run by Jena's start-up,
 * turns the fork's switch off unless the system property jena.rdfarray is set. The test
 * suite itself runs with jena.rdfarray=true (pom.xml), so the default is checked here
 * directly and in a fresh JVM without the property.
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
        boolean before = RDFArray.isEnabled();
        try {
            RDFArray.setEnabled(true);
            InitBeakGraph.applyDefault(null);
            assertFalse(RDFArray.isEnabled(), "no property: BeakGraph's default, off");
            RDFArray.setEnabled(true);
            InitBeakGraph.applyDefault("true");
            assertTrue(RDFArray.isEnabled(), "a set property has decided already");
            RDFArray.setEnabled(false);
            InitBeakGraph.applyDefault("false");
            assertFalse(RDFArray.isEnabled());
        } finally {
            RDFArray.setEnabled(before);
        }
    }

    /** The command line in a JVM of its own, without jena.rdfarray: Turtle lists, format v6. */
    @Test
    void aFreshCommandLineHasRdfArrayOff() throws Exception {
        Path src = dir.resolve("src");
        Files.createDirectories(src);
        Files.writeString(src.resolve("a.ttl"), "@prefix : <http://ex.org/> .\n:a :list ( 1 2 ) .\n");
        Path out = dir.resolve("out");

        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        List<String> command = new ArrayList<>(List.of(java,
                "--enable-native-access=ALL-UNNAMED", "--sun-misc-unsafe-memory-access=allow",
                "-cp", System.getProperty("java.class.path"),
                "com.ebremer.beakgraph.cmdline.BeakGraphCLI", "-src", src.toString(), "-dest", out.toString()));
        Process jvm = new ProcessBuilder(command)
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .start();
        assertTrue(jvm.waitFor(180, TimeUnit.SECONDS), "the conversion ends");
        assertEquals(0, jvm.exitValue());

        try (BeakGraph bg = BG.getBeakGraph(out.resolve("a.h5").toFile())) {
            assertEquals(6, ((HDF5Reader) bg.getReader()).getFormatVersion());
            var dsg = bg.getDataset().asDatasetGraph();
            assertTrue(dsg.stream().noneMatch(q -> q.getObject().isNodeSeq()));
            assertEquals(2, dsg.stream().filter(q -> q.getPredicate().equals(RDF.Nodes.first)).count());
        }
    }
}
