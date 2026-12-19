package com.ebremer.beakgraph.rdfarray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ebremer.beakgraph.SeqIso;
import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.query.ResultSet;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFDataMgr;
import org.apache.jena.riot.RDFFormat;
import org.apache.jena.riot.RDFParser;
import org.apache.jena.riot.RDFWriterRegistry;
import org.apache.jena.riot.resultset.ResultSetLang;
import org.apache.jena.riot.rowset.RowSetReaderRegistry;
import org.apache.jena.riot.rowset.RowSetWriterRegistry;
import org.apache.jena.riot.system.StreamRDF;
import org.apache.jena.riot.system.StreamRDFOps;
import org.apache.jena.riot.system.StreamRDFWriter;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.DatasetGraphFactory;
import org.apache.jena.sparql.core.Quad;
import org.apache.jena.sparql.core.Var;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.exec.RowSet;
import org.apache.jena.sparql.exec.RowSetStream;
import org.apache.jena.sparql.resultset.ResultsWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The writers of RDF-array sequences, and the readers of results that hold them (STOCKJENA.md §2.6). */
@Isolated
class RdfArrayWritersTest {

    private static final Var V = Var.alloc("v");
    private static final Node A = NodeFactory.createURI("http://example/a");
    private static final Node P = NodeFactory.createURI("http://example/p");
    private static final Node ONE = NodeFactory.createLiteralDT("1", org.apache.jena.datatypes.xsd.XSDDatatype.XSDinteger);
    private static final Node QUOTED = NodeFactory.createLiteralString("a \"q\", \\ \n\tz");
    private static final Node NESTED = SeqTerms.create(A, SeqTerms.UNDEF, SeqTerms.create(), SeqTerms.create(ONE, QUOTED),
            NodeFactory.createTripleTerm(A, P, SeqTerms.create(NodeFactory.createLiteralLang("x", "en"))));

    private boolean before;

    @BeforeEach
    void on() {
        before = SeqTerms.enabled();
        SeqTerms.setEnabled(true);
    }

    @AfterEach
    void restore() {
        SeqTerms.setEnabled(before);
    }

    private static RowSet rows(Node... values) {
        List<Binding> all = new ArrayList<>();
        for (Node v : values) {
            all.add(Binding.builder().add(V, v).build());
        }
        return RowSetStream.create(List.of(V), all.iterator());
    }

    private static String write(Lang lang, Node... values) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ResultsWriter.create().lang(lang).write(out, rows(values));
        return out.toString(StandardCharsets.UTF_8);
    }

    private static List<Node> read(Lang lang, String text) {
        RowSet rs = RowSetReaderRegistry.createReader(lang)
                .read(new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)), null);
        List<Node> all = new ArrayList<>();
        rs.forEachRemaining(b -> all.add(b.get(V)));
        return all;
    }

    @Test
    void resultsRoundTrip() {
        for (Lang lang : List.of(ResultSetLang.RS_JSON, ResultSetLang.RS_XML, ResultSetLang.RS_TSV)) {
            String text = write(lang, NESTED, SeqTerms.create(), A);
            assertEquals(List.of(NESTED, SeqTerms.create(), A), read(lang, text), lang + "\n" + text);
        }
    }

    @Test
    void blankNodeInsideAndOutsideASequenceIsOneLabel() {
        Node b = NodeFactory.createBlankNode();
        for (Lang lang : List.of(ResultSetLang.RS_JSON, ResultSetLang.RS_XML)) {
            List<Node> back = read(lang, write(lang, SeqTerms.create(b), b));
            assertEquals(back.get(1), SeqTerms.elements(back.get(0)).get(0), lang.toString());
        }
        assertEquals("v\r\n(_:b0)\r\n_:b0\r\n", write(ResultSetLang.RS_CSV, SeqTerms.create(b), b));
    }

    @Test
    void csvIsOneCell() {
        assertEquals("v\r\n\"(http://example/a undef (\"\"1\"\"))\"\r\n()\r\n",
                write(ResultSetLang.RS_CSV, SeqTerms.create(A, SeqTerms.UNDEF, SeqTerms.create(ONE)), SeqTerms.create()));
    }

    @Test
    void textSpellsASequenceAsTurtle() {
        assertTrue(write(ResultSetLang.RS_Text, SeqTerms.create(A, SeqTerms.UNDEF, ONE)).contains("| ( <http://example/a> undef 1 ) |"));
    }

    private static final String DATA = "PREFIX : <http://example/> :s :p ( 1 undef ( :a ) () \"x\"@en ) ; :q 1 , 2 .\n";
    private static final String BLANK = DATA + ":t :p ( _:b ) . _:b :q 1 . :u :r [ :q 2 ] .\n";
    private static final String LADDER = "PREFIX : <http://example/> PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>\n"
            + ":s :p _:c . _:c rdf:first 1 ; rdf:rest rdf:nil . :s :q rdf:nil .\n";

    @ParameterizedTest
    @ValueSource(strings = {DATA, BLANK, LADDER})
    void graphsRoundTrip(String ttl) {
        Graph g = RDFParser.fromString(ttl, Lang.TURTLE).toGraph();
        for (RDFFormat f : SeqRdfWriters.GRAPHS) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            RDFDataMgr.write(out, g, f);
            same(g, out, f);
        }
        for (RDFFormat f : SeqRdfWriters.STREAMS) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            StreamRDF s = StreamRDFWriter.getWriterStream(out, f);
            s.start();
            StreamRDFOps.sendGraphToStream(g, s);
            s.finish();
            same(g, out, f);
        }
    }

    private static void same(Graph g, ByteArrayOutputStream out, RDFFormat f) {
        String text = out.toString(StandardCharsets.UTF_8);
        Graph back = RDFParser.fromString(text, f.getLang()).toDatasetGraph().getDefaultGraph();
        assertTrue(SeqIso.isomorphic(g, back), f + "\n" + text);
    }

    @Test
    void datasetsRoundTrip() {
        DatasetGraph dsg = DatasetGraphFactory.create();
        Graph g = RDFParser.fromString(BLANK, Lang.TURTLE).toGraph();
        g.find().forEachRemaining(t -> dsg.add(new Quad(A, t)));
        // Turtle and TriG do not read a sequence inside a triple term, so not NESTED.
        Node seq = SeqTerms.create(A, SeqTerms.UNDEF, SeqTerms.create(ONE, QUOTED));
        dsg.getDefaultGraph().add(A, P, seq);
        for (RDFFormat f : List.of(RDFFormat.TRIG_PRETTY, RDFFormat.TRIG_BLOCKS, RDFFormat.TRIG_FLAT, RDFFormat.NQUADS,
                RDFFormat.NQUADS_ASCII)) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            RDFDataMgr.write(out, dsg, f);
            String text = out.toString(StandardCharsets.UTF_8);
            DatasetGraph back = RDFParser.fromString(text, f.getLang()).toDatasetGraph();
            assertTrue(back.getDefaultGraph().contains(A, P, seq), f + "\n" + text);
            assertTrue(SeqIso.isomorphic(g, back.getGraph(A)), f + "\n" + text);
        }
    }

    /** Pretty Turtle stays pretty, with object lists, unless it would write a list as a sequence. */
    @Test
    void prettyWhereItCanBe() {
        assertTrue(SeqRdfWriters.prettySafe(RDFParser.fromString(DATA, Lang.TURTLE).toGraph()));
        assertFalse(SeqRdfWriters.prettySafe(RDFParser.fromString(BLANK, Lang.TURTLE).toGraph()));
        assertFalse(SeqRdfWriters.prettySafe(RDFParser.fromString(LADDER, Lang.TURTLE).toGraph()));
    }

    @Test
    void offPutsStocksBack() {
        Object graph = RDFWriterRegistry.getWriterGraphFactory(RDFFormat.TURTLE_PRETTY);
        Object dataset = RDFWriterRegistry.getWriterDatasetFactory(RDFFormat.TRIG_PRETTY);
        assertTrue(RdfArrayWriters.registered(RDFFormat.TURTLE_PRETTY, ResultSetLang.RS_JSON));
        SeqTerms.setEnabled(false);
        assertFalse(RdfArrayWriters.registered(RDFFormat.TURTLE_PRETTY, ResultSetLang.RS_JSON));
        assertNotSame(graph, RDFWriterRegistry.getWriterGraphFactory(RDFFormat.TURTLE_PRETTY));
        assertNotSame(dataset, RDFWriterRegistry.getWriterDatasetFactory(RDFFormat.TRIG_PRETTY));
        assertSame(org.apache.jena.riot.rowset.rw.RowSetWriterJSON.factory, RowSetWriterRegistry.getFactory(ResultSetLang.RS_JSON));
        assertSame(org.apache.jena.riot.rowset.rw.RowSetReaderXML.factory, RowSetReaderRegistry.getFactory(ResultSetLang.RS_XML));
        for (RDFFormat f : SeqRdfWriters.STREAMS) {
            StreamRDF s = StreamRDFWriter.getWriterStream(new ByteArrayOutputStream(), f);
            StreamRDF inner = s instanceof org.apache.jena.riot.system.StreamRDFWrapper w ? w.get() : s;
            assertTrue(inner.getClass().getName().startsWith("org.apache.jena."), f + " " + inner.getClass());
        }
    }

    /** A store that holds sequences can be opened with rdf-array off: the endpoint and -export still spell them. */
    @Test
    void theEndpointsWritersDoNotAskTheSwitch() {
        SeqTerms.setEnabled(false);
        ByteArrayOutputStream json = new ByteArrayOutputStream();
        RdfArrayWriters.write(json, ResultSet.adapt(rows(SeqTerms.create(SeqTerms.UNDEF))), ResultSetLang.RS_JSON);
        assertTrue(json.toString(StandardCharsets.UTF_8).contains("\"seq\""));
        ByteArrayOutputStream nt = new ByteArrayOutputStream();
        StreamRDF s = RdfArrayWriters.stream(nt, RDFFormat.NTRIPLES);
        s.start();
        s.triple(org.apache.jena.graph.Triple.create(A, P, SeqTerms.create(SeqTerms.UNDEF)));
        s.finish();
        assertEquals("<http://example/a> <http://example/p> ( undef ) .\n", nt.toString(StandardCharsets.UTF_8));
    }
}
