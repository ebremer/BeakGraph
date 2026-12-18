package com.ebremer.beakgraph.rdfarray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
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
import java.util.List;
import java.util.stream.Stream;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.query.QueryExecution;
import org.apache.jena.query.QueryExecutionFactory;
import org.apache.jena.query.QueryParseException;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFParser;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.DatasetGraphFactory;
import org.apache.jena.sparql.util.IsoMatcher;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * rdf-array off ({@code -rdfarray false}, {@link SeqTerms#setEnabled}): a Turtle collection
 * is an {@code rdf:first}/{@code rdf:rest} list, as on a build without rdf-array; every engine
 * stores it so and stamps the store format v6; SPARQL's collections are lists too and the rest
 * of SPARQL-array is refused; a sequence term is refused at ingest.
 */
@Isolated
class RdfArraySwitchTest {

    static final String TTL = """
        @prefix : <http://ex.org/> .
        :a :list ( 1 2 ( 3 ) [ :q "x" ] ) .
        :a :empty () .
        ( :x :y ) :p :o .
        :a :plain "no list" .
        """;

    @TempDir
    Path dir;

    private boolean before;

    @BeforeEach
    void off() {
        before = SeqTerms.enabled();
        SeqTerms.setEnabled(false);
    }

    @AfterEach
    void restore() {
        SeqTerms.setEnabled(before);
    }

    static Stream<WriterEngines.Engine> engines() {
        return WriterEngines.all();
    }

    private File build(WriterEngines.Engine engine, String turtle) throws Exception {
        Path src = dir.resolve(engine.name() + ".ttl");
        Files.writeString(src, turtle);
        File dest = dir.resolve(engine.name() + ".h5").toFile();
        engine.buildStore(src.toFile(), dest);
        return dest;
    }

    private static DatasetGraph stored(BeakGraph bg) {
        DatasetGraph got = DatasetGraphFactory.create();
        bg.getDataset().asDatasetGraph().find().forEachRemaining(got::add);
        return got;
    }

    private static boolean ask(BeakGraph bg, String query) {
        try (QueryExecution qe = QueryExecutionFactory.create("PREFIX : <http://ex.org/> " + query, bg.getDataset())) {
            return qe.execAsk();
        }
    }

    @ParameterizedTest
    @MethodSource("engines")
    void everyEngineStoresListsOfCellsAsFormatSix(WriterEngines.Engine engine) throws Exception {
        File store = build(engine, TTL);
        try (BeakGraph bg = BG.getBeakGraph(store)) {
            HDF5Reader reader = (HDF5Reader) bg.getReader();
            assertEquals(6, reader.getFormatVersion(), engine.name());
            assertEquals(0L, ((PositionalDictionaryReader) reader.getDictionary()).numSlots());

            DatasetGraph expected = RDFParser.fromString(TTL, Lang.TURTLE).toDatasetGraph();
            DatasetGraph got = stored(bg);
            assertEquals(expected.getDefaultGraph().size(), got.getDefaultGraph().size(), engine.name());
            assertTrue(got.stream().noneMatch(q -> SeqTerms.isSeq(q.getObject()) || SeqTerms.isSeq(q.getSubject())));
            assertTrue(IsoMatcher.isomorphic(expected, got), engine.name() + ": the stored lists are not Jena's");

            // The query's collections are lists of cells too, and () is rdf:nil.
            assertTrue(ask(bg, "ASK { :a :list ( 1 2 ( 3 ) [ :q \"x\" ] ) ; :empty () . ( :x :y ) :p :o }"),
                       engine.name());
            assertFalse(ask(bg, "ASK { :a :list ( 1 2 ) }"), engine.name());
        }
    }

    @Test
    void sparqlArraySyntaxIsRefused() throws Exception {
        File store = build(WriterEngines.selected(), TTL);
        try (BeakGraph bg = BG.getBeakGraph(store)) {
            for (String q : List.of("ASK { :a :list ( 1 ... ) }",
                                    "ASK { :a :list ?l UNNEST(?l AS ?x) }",
                                    "ASK { :a :list ?l FILTER(SEQLEN(?l) = 4) }")) {
                assertThrows(QueryParseException.class, () -> ask(bg, q), q);
            }
        }
    }

    @Test
    void aSequenceTermIsRefusedAtIngest() {
        var seq = SeqTerms.create(List.of(NodeFactory.createLiteralString("x")));
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> SeqTerms.walk(seq, null));
        assertTrue(ex.getMessage().contains("rdf-array off"), ex.getMessage());
    }

    @Test
    void onStoresSequencesAsFormatSeven() throws Exception {
        SeqTerms.setEnabled(true);
        File store = build(WriterEngines.selected(), TTL.replace("( :x :y ) :p :o .\n", ""));
        try (BeakGraph bg = BG.getBeakGraph(store)) {
            assertEquals(7, ((HDF5Reader) bg.getReader()).getFormatVersion());
            assertTrue(stored(bg).stream().anyMatch(q -> SeqTerms.isSeq(q.getObject())));
            assertTrue(ask(bg, "ASK { :a :list ( 1 ... ) }"));
        }
    }
}
