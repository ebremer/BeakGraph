package com.ebremer.beakgraph.rdfarray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ebremer.beakgraph.BG;
import com.ebremer.beakgraph.WriterEngines;
import com.ebremer.beakgraph.core.BeakGraph;
import com.ebremer.beakgraph.core.lib.SeqTerms;
import com.ebremer.beakgraph.hdf5.readers.HDF5Reader;
import com.ebremer.beakgraph.hdf5.readers.PositionalDictionaryReader;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.jena.graph.Node;
import org.apache.jena.query.QueryExecution;
import org.apache.jena.query.QueryExecutionFactory;
import org.apache.jena.query.ResultSetFormatter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Looking up a sequence that was not read from the store - one written in a query, or made by a program - looks
 * up its elements on the way, in the same cache. That used to happen inside the cache's own computation, which
 * Caffeine forbids: {@code IllegalStateException: Recursive update}, whenever an element's key fell in the bin
 * of the sequence's (BG-465). Mostly a young cache does, so each lookup here has a reader of its own.
 */
class SequenceLookupTest {

    private static final int FLAT = 120;

    @TempDir
    static Path dir;

    private static File store() throws Exception {
        StringBuilder ttl = new StringBuilder("@prefix : <http://ex.org/> .\n");
        for (int i = 0; i < FLAT; i++) {
            ttl.append(":s").append(i).append(" :p ( ").append(i % 100).append(' ').append(i * 7 % 101).append(" \"x").append(i).append("\" ) .\n");
        }
        ttl.append(":n :p ( () ( () ) ( ( () ) ) ) , ( ( 1 2 ) ( 3 ( 4 undef ) ) ) , ( <<( :a :b 5 )>> ( 6 ) ) .\n");
        Path src = dir.resolve("lookup.ttl");
        Files.writeString(src, ttl);
        File out = dir.resolve("lookup.h5").toFile();
        WriterEngines.selected().buildStore(src.toFile(), out);
        return out;
    }

    /** A copy of a sequence read from a store, which has no id to be found by. */
    private static Node copy(Node n) {
        if (!SeqTerms.isSeq(n)) {
            return n;
        }
        List<Node> elements = new ArrayList<>();
        SeqTerms.elements(n).forEach(e -> elements.add(copy(e)));
        return SeqTerms.create(elements);
    }

    private static PositionalDictionaryReader dictionary(BeakGraph bg) {
        return (PositionalDictionaryReader) ((HDF5Reader) bg.getReader()).getDictionary();
    }

    @Test
    void everySequenceIsFoundByAReaderThatHasSeenNothing() throws Exception {
        File store = store();
        List<Node> sequences = new ArrayList<>();
        long first;
        try (BeakGraph bg = BG.getBeakGraph(store)) {
            PositionalDictionaryReader d = dictionary(bg);
            first = d.firstSequenceObjectId();
            for (long id = first; id <= d.lastSequenceObjectId(); id++) {
                sequences.add(copy(d.getObjects().extract(id)));
            }
        }
        assertTrue(sequences.size() > FLAT);
        for (int i = 0; i < sequences.size(); i++) {
            try (BeakGraph bg = BG.getBeakGraph(store)) {
                assertEquals(first + i, dictionary(bg).getObjects().locate(sequences.get(i)), sequences.get(i).toString());
            }
        }
        // And one that the store does not hold, though it holds the elements.
        try (BeakGraph bg = BG.getBeakGraph(store)) {
            Node n = sequences.get(sequences.size() - 1);
            assertTrue(dictionary(bg).getObjects().locate(SeqTerms.create(List.of(n, n))) < 1);
        }
    }

    @Test
    void aSequenceInTheFirstQueryIsFound() throws Exception {
        File store = store();
        for (int i = 0; i < FLAT; i++) {
            String q = "PREFIX : <http://ex.org/> SELECT ?s { ?s :p ( " + i % 100 + " " + i * 7 % 101 + " \"x" + i + "\" ) }";
            try (BeakGraph bg = BG.getBeakGraph(store);
                 QueryExecution qe = QueryExecutionFactory.create(q, bg.getDataset())) {
                assertEquals(1, ResultSetFormatter.consume(qe.execSelect()), q);
            }
        }
    }
}
