package com.ebremer.beakgraph.cmdline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ebremer.beakgraph.BG;
import com.ebremer.beakgraph.core.BeakGraph;
import com.ebremer.beakgraph.core.lib.SeqTerms;
import com.ebremer.beakgraph.hdf5.readers.HDF5Reader;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

/**
 * {@code -rdfarray false}: the conversion reads collections as rdf:first/rdf:rest lists and
 * stamps the store format v6; {@code -arrays}, {@code -arrays-only} and {@code -seqindex},
 * which need sequences, are refused with it; {@code -rdfarray true} keeps sequences. The default,
 * off, is checked in a fresh JVM by {@code InitBeakGraphTest}.
 */
@Isolated
class RdfArraySwitchCliTest {

    private static final String TTL = "@prefix : <http://ex.org/> .\n:a :list ( 1 2 ) .\n";

    @TempDir
    Path dir;

    private boolean before;

    @BeforeEach
    void remember() {
        before = SeqTerms.enabled();
    }

    @AfterEach
    void restore() {
        // run() sets the JVM-wide switch, as the command line's one process would.
        SeqTerms.setEnabled(before);
    }

    private record Run(int code, String err) {}

    private static Run run(String... args) throws Exception {
        PrintStream err0 = System.err;
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        try {
            System.setErr(new PrintStream(err, true, StandardCharsets.UTF_8));
            int code = BeakGraphCLI.run(args);
            return new Run(code, err.toString(StandardCharsets.UTF_8));
        } finally {
            System.setErr(err0);
        }
    }

    private Path source() throws Exception {
        Path src = dir.resolve("src");
        Files.createDirectories(src);
        Files.writeString(src.resolve("a.ttl"), TTL);
        return src;
    }

    private static long version(Path store) throws Exception {
        try (BeakGraph bg = BG.getBeakGraph(store.toFile())) {
            return ((HDF5Reader) bg.getReader()).getFormatVersion();
        }
    }

    private static boolean holdsSequence(Path store) throws Exception {
        try (BeakGraph bg = BG.getBeakGraph(store.toFile())) {
            return bg.getDataset().asDatasetGraph().stream().anyMatch(q -> SeqTerms.isSeq(q.getObject()));
        }
    }

    @Test
    void offConvertsListsToFormatSix() throws Exception {
        Path out = dir.resolve("off");
        Run r = run("-rdfarray", "false", "-src", source().toString(), "-dest", out.toString());
        assertEquals(0, r.code(), r.err());
        Path store = out.resolve("a.h5");
        assertEquals(6, version(store));
        assertFalse(holdsSequence(store));
    }

    @Test
    void onConvertsSequencesToFormatSeven() throws Exception {
        Path out = dir.resolve("on");
        Run r = run("-rdfarray", "true", "-src", source().toString(), "-dest", out.toString());
        assertEquals(0, r.code(), r.err());
        Path store = out.resolve("a.h5");
        assertEquals(7, version(store));
        assertTrue(holdsSequence(store));
    }

    @Test
    void offRefusesTheArrayOptions() throws Exception {
        for (String option : new String[] {"-arrays", "-arrays-only", "-seqindex"}) {
            Run r = run("-rdfarray", "false", option, "-src", source().toString(),
                        "-dest", dir.resolve("refused").toString());
            assertEquals(1, r.code(), option);
            assertTrue(r.err().contains("rdf-array is off"), option + ": " + r.err());
            assertFalse(Files.exists(dir.resolve("refused").resolve("a.h5")), option);
        }
    }
}
