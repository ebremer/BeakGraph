/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*
 * Adapted for BeakGraph from Apache Jena's rdf-array branch, TestLangSequences
 * (Apache License 2.0, the ASF header above retained): the cases that read,
 * on BeakGraph's readers. The cases on undef, quads, errors, nesting and the
 * registration are BeakGraph's.
 */

package com.ebremer.beakgraph.rdfarray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.io.ByteArrayInputStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.jena.datatypes.xsd.XSDDatatype;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFParser;
import org.apache.jena.riot.RDFParserRegistry;
import org.apache.jena.riot.ReaderRIOTFactory;
import org.apache.jena.riot.RiotException;
import org.apache.jena.riot.lang.RiotParsers;
import org.apache.jena.riot.system.ErrorHandlerFactory;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.Quad;
import org.apache.jena.vocabulary.RDF;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/**
 * BeakGraph's readers on stock Jena ({@link RdfArrayReaders}, STOCKJENA.md §2.2): with rdf-array
 * on, {@code ( e1 e2 )} in Turtle, N3, TriG, N-Triples and N-Quads is one sequence term, not a
 * list of {@code rdf:first}/{@code rdf:rest} triples; off, the readers are the ones Jena had. The
 * reading half of the Jena fork's {@code TestLangSequences}, and the registration.
 */
@Isolated
class RdfArrayReadersTest {

    private static final List<Lang> LANGS = List.of(Lang.TURTLE, Lang.N3, Lang.TRIG, Lang.NTRIPLES, Lang.NQUADS);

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

    private static Graph parse(String str, Lang lang) {
        return RDFParser.fromString(str, lang).errorHandler(ErrorHandlerFactory.errorHandlerStrictNoLogging).toGraph();
    }

    private static Node object(String str, Lang lang) {
        Graph g = parse(str, lang);
        assertEquals(1, g.size(), str);
        return g.find().next().getObject();
    }

    private static Node integer(String lex) {
        return NodeFactory.createLiteralDT(lex, XSDDatatype.XSDinteger);
    }

    private static Node uri(String u) {
        return NodeFactory.createURI(u);
    }

    private static void refused(String str, Lang lang) {
        assertThrows(RiotException.class, () -> parse(str, lang), lang + ": " + str);
    }

    @Test
    void aTurtleCollectionIsOneTermInOneTriple() {
        for (Lang lang : List.of(Lang.TURTLE, Lang.N3)) {
            Graph g = parse("<http://x> <http://p> (1 2) .", lang);
            assertEquals(1, g.size());
            assertEquals(SeqTerms.create(integer("1"), integer("2")), g.find().next().getObject());
            assertFalse(g.contains(Node.ANY, RDF.Nodes.first, Node.ANY));
            assertFalse(g.contains(Node.ANY, RDF.Nodes.rest, Node.ANY));
        }
    }

    @Test
    void theEmptySequenceIsNotNil() {
        Node o = object("<http://x> <http://p> () .", Lang.TURTLE);
        assertEquals(SeqTerms.create(), o);
        assertNotEquals(RDF.Nodes.nil, o);
    }

    @Test
    void nestedSequencesAndABlankNodePropertyList() {
        Graph g = parse("<http://x> <http://p> ((1 2) [ <http://q> 3 ]) .", Lang.TURTLE);
        assertEquals(2, g.size());
        List<Node> elements = SeqTerms.elements(g.find(uri("http://x"), Node.ANY, Node.ANY).next().getObject());
        assertEquals(2, elements.size());
        assertEquals(SeqTerms.create(integer("1"), integer("2")), elements.get(0));
        assertTrue(elements.get(1).isBlank());
        assertTrue(g.contains(elements.get(1), uri("http://q"), integer("3")));
    }

    @Test
    void undefIsAnEmptySlotInAnyCase() {
        Node expected = SeqTerms.create(integer("1"), SeqTerms.UNDEF, SeqTerms.create(SeqTerms.UNDEF));
        assertEquals(expected, object("<http://x> <http://p> (1 undef (UNDEF)) .", Lang.TURTLE));
        String one = "\"1\"^^<http://www.w3.org/2001/XMLSchema#integer>";
        assertEquals(expected, object("<http://x> <http://p> ( " + one + " Undef ( undef ) ) .", Lang.NTRIPLES));
        for (Lang lang : List.of(Lang.TURTLE, Lang.NTRIPLES)) {
            refused("<http://x> <http://p> undef .", lang);
            refused("undef <http://p> <http://o> .", lang);
        }
    }

    /** The parser reads one, as the fork's did; a BeakGraph store refuses it (SPECIFICATIONS.md §9.5). */
    @Test
    void aSequenceParsesAsASubject() {
        for (Lang lang : List.of(Lang.TURTLE, Lang.NTRIPLES)) {
            Graph g = parse("( <http://a> <http://b> ) <http://p> <http://o> .", lang);
            assertEquals(1, g.size());
            assertEquals(SeqTerms.create(uri("http://a"), uri("http://b")), g.find().next().getSubject());
        }
    }

    @Test
    void quadsCarrySequencesInTheirGraph() {
        Quad expected = Quad.create(uri("http://g"), uri("http://x"), uri("http://p"),
                SeqTerms.create(uri("http://a"), SeqTerms.create()));
        for (Lang lang : List.of(Lang.TRIG, Lang.NQUADS)) {
            String str = lang == Lang.TRIG ? "<http://g> { <http://x> <http://p> ( <http://a> () ) }"
                                           : "<http://x> <http://p> ( <http://a> ( ) ) <http://g> .";
            DatasetGraph dsg = RDFParser.fromString(str, lang).toDatasetGraph();
            assertEquals(List.of(expected), dsg.stream().toList(), lang.getName());
        }
    }

    @Test
    void aTripleTermMayBeAnElement() {
        Node tt = NodeFactory.createTripleTerm(uri("http://s"), uri("http://p"), uri("http://o"));
        for (Lang lang : List.of(Lang.TURTLE, Lang.NTRIPLES)) {
            assertEquals(SeqTerms.create(tt),
                    object("<http://x> <http://p> ( <<( <http://s> <http://p> <http://o> )>> ) .", lang));
        }
    }

    /** A ladder written out as triples is data like any other: nothing turns it into a sequence. */
    @Test
    void anExplicitLadderStaysTriples() {
        String first = "<" + RDF.first.getURI() + ">";
        String rest = "<" + RDF.rest.getURI() + ">";
        String nil = "<" + RDF.nil.getURI() + ">";
        String nt = "<http://x> <http://p> _:b0 .\n_:b0 " + first + " \"a\" .\n_:b0 " + rest + " " + nil + " .\n";
        for (Lang lang : LANGS) {
            DatasetGraph dsg = RDFParser.fromString(nt, lang).toDatasetGraph();
            assertEquals(3, dsg.getDefaultGraph().size(), lang.getName());
            assertTrue(dsg.stream().noneMatch(q -> SeqTerms.isSeq(q.getObject())), lang.getName());
        }
    }

    @Test
    void anUnterminatedSequenceIsAnError() {
        for (Lang lang : LANGS) {
            refused("<http://x> <http://p> ( <http://a> ", lang);
            refused("<http://x> <http://p> ( <http://a> .", lang);
            refused("<http://x> <http://p> <http://a> ) .", lang);
        }
    }

    /** Stock Jena 6.3.0's nesting limit, 500, holds for sequences too. */
    @Test
    void nestingIsBounded() {
        for (Lang lang : List.of(Lang.TURTLE, Lang.NTRIPLES)) {
            assertTrue(SeqTerms.isSeq(object("<http://x> <http://p> " + "( ".repeat(400) + ") ".repeat(400) + ".", lang)));
            refused("<http://x> <http://p> " + "( ".repeat(600) + ") ".repeat(600) + ".", lang);
        }
    }

    @Test
    void streamsAndReadersReadAlike() {
        String ttl = "<x> <p> ( <a> undef ) .";
        Graph bytes = RDFParser.source(new ByteArrayInputStream(ttl.getBytes(StandardCharsets.UTF_8)))
                .lang(Lang.TURTLE).base("http://ex.org/").toGraph();
        Graph chars = RDFParser.create().source(new StringReader(ttl)).lang(Lang.TURTLE).base("http://ex.org/").toGraph();
        Node expected = SeqTerms.create(uri("http://ex.org/a"), SeqTerms.UNDEF);
        assertEquals(expected, bytes.find().next().getObject());
        assertEquals(expected, chars.find().next().getObject());
    }

    @Test
    void offPutsJenasReadersBack() {
        LANGS.forEach(lang -> assertTrue(RdfArrayReaders.registered(lang), lang.getName()));
        SeqTerms.setEnabled(false);
        LANGS.forEach(lang -> assertFalse(RdfArrayReaders.registered(lang), lang.getName()));
        assertSame(RiotParsers.factoryTTL, RDFParserRegistry.getFactory(Lang.TURTLE));
        assertSame(RiotParsers.factoryTTL, RDFParserRegistry.getFactory(Lang.N3));
        assertSame(RiotParsers.factoryTRIG, RDFParserRegistry.getFactory(Lang.TRIG));
        assertSame(RiotParsers.factoryNT, RDFParserRegistry.getFactory(Lang.NTRIPLES));
        assertSame(RiotParsers.factoryNQ, RDFParserRegistry.getFactory(Lang.NQUADS));

        Graph g = parse("<http://x> <http://p> ( 1 2 ) .", Lang.TURTLE);
        assertEquals(5, g.size(), "a list of two cells and the triple that names it");
        refused("<http://x> <http://p> ( <http://a> ) .", Lang.NTRIPLES);
        refused("<http://x> <http://p> ( undef ) .", Lang.TURTLE);

        SeqTerms.setEnabled(false);     // again: nothing to put back
        assertSame(RiotParsers.factoryTTL, RDFParserRegistry.getFactory(Lang.TURTLE));
        SeqTerms.setEnabled(true);
        SeqTerms.setEnabled(true);      // twice: what was replaced is still Jena's
        SeqTerms.setEnabled(false);
        assertSame(RiotParsers.factoryTTL, RDFParserRegistry.getFactory(Lang.TURTLE));
    }

    /** A program's own reader comes back when rdf-array is turned off, and one it registers meanwhile is left alone. */
    @Test
    void aProgramsOwnReaderIsKept() {
        SeqTerms.setEnabled(false);
        ReaderRIOTFactory own = (lang, profile) -> RiotParsers.factoryTTL.create(lang, profile);
        try {
            RDFParserRegistry.registerLangTriples(Lang.TURTLE, own);
            SeqTerms.setEnabled(true);
            assertTrue(RdfArrayReaders.registered(Lang.TURTLE));
            SeqTerms.setEnabled(false);
            assertSame(own, RDFParserRegistry.getFactory(Lang.TURTLE));

            RDFParserRegistry.registerLangTriples(Lang.TURTLE, RiotParsers.factoryTTL);
            SeqTerms.setEnabled(true);
            RDFParserRegistry.registerLangTriples(Lang.TURTLE, own);
            SeqTerms.setEnabled(false);
            assertSame(own, RDFParserRegistry.getFactory(Lang.TURTLE));
        } finally {
            RDFParserRegistry.registerLangTriples(Lang.TURTLE, RiotParsers.factoryTTL);
        }
    }
}
