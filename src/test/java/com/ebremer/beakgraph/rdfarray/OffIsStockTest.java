package com.ebremer.beakgraph.rdfarray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.io.ByteArrayOutputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.jena.atlas.iterator.Iter;
import org.apache.jena.query.ARQ;
import org.apache.jena.query.Dataset;
import org.apache.jena.query.QueryExecution;
import org.apache.jena.query.Syntax;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFFormat;
import org.apache.jena.riot.RDFLanguages;
import org.apache.jena.riot.RDFParserRegistry;
import org.apache.jena.riot.RDFWriterRegistry;
import org.apache.jena.riot.rowset.RowSetReaderRegistry;
import org.apache.jena.riot.rowset.RowSetWriterRegistry;
import org.apache.jena.riot.system.StreamRDF;
import org.apache.jena.riot.system.StreamRDFWrapper;
import org.apache.jena.riot.system.StreamRDFWriter;
import org.apache.jena.sparql.core.describe.DescribeHandlerFactory;
import org.apache.jena.sparql.core.describe.DescribeHandlerRegistry;
import org.apache.jena.sparql.function.FunctionRegistry;
import org.apache.jena.sparql.lang.SPARQLParserRegistry;
import org.apache.jena.sparql.pfunction.PropertyFunctionRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

/**
 * rdf-array off is stock Jena: BeakGraph has registered nothing, and after it was on, Jena's registries hold
 * the very objects they held before, in their order (STOCKJENA.md §2.8).
 */
@Isolated
class OffIsStockTest {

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

    /** What each of Jena's registries holds that BeakGraph replaces something in. */
    private static Map<String, Object> registries() {
        Map<String, Object> all = new TreeMap<>();
        for (Lang lang : RDFLanguages.getRegisteredLanguages()) {
            all.put("read " + lang, RDFParserRegistry.getFactory(lang));
            all.put("read kinds " + lang, RDFParserRegistry.isTriples(lang) + " " + RDFParserRegistry.isQuads(lang));
            all.put("write default " + lang, RDFWriterRegistry.defaultSerialization(lang));
            all.put("stream default " + lang, StreamRDFWriter.defaultSerialization(lang));
            all.put("read results " + lang, RowSetReaderRegistry.getFactory(lang));
            all.put("write results " + lang, RowSetWriterRegistry.getFactory(lang));
        }
        for (RDFFormat f : RDFWriterRegistry.registeredGraphFormats()) {
            all.put("write graph " + f, RDFWriterRegistry.getWriterGraphFactory(f));
        }
        for (RDFFormat f : RDFWriterRegistry.registeredDatasetFormats()) {
            all.put("write dataset " + f, RDFWriterRegistry.getWriterDatasetFactory(f));
        }
        for (RDFFormat f : StreamRDFWriter.registered()) {
            // Jena does not give a stream writer's factory back, so this is what it makes.
            StreamRDF s = StreamRDFWriter.getWriterStream(new ByteArrayOutputStream(), f, ARQ.getContext().copy());
            all.put("stream " + f, (s instanceof StreamRDFWrapper w ? w.get() : s).getClass());
        }
        for (Syntax s : List.of(Syntax.syntaxSPARQL_10, Syntax.syntaxSPARQL_11, Syntax.syntaxSPARQL_12, Syntax.syntaxARQ)) {
            all.put("query " + s, SPARQLParserRegistry.findFactory(s));
        }
        Set<String> functions = new TreeSet<>();
        FunctionRegistry.get().keys().forEachRemaining(functions::add);
        all.put("functions", functions);
        Set<String> propertyFunctions = new TreeSet<>();
        PropertyFunctionRegistry.get().keys().forEachRemaining(propertyFunctions::add);
        all.put("property functions", propertyFunctions);
        all.put("describe", Iter.toList(DescribeHandlerRegistry.get().handlers()));
        return all;
    }

    @Test
    void offHoldsJenasOwn() {
        registries().forEach((name, held) -> {
            Object one = held instanceof List<?> l ? l.get(0) : held;
            if (one != null && !(one instanceof String) && !(one instanceof Set)) {
                String type = (one instanceof Class<?> c ? c : one.getClass()).getName();
                assertTrue(type.startsWith("org.apache.jena."), name + " is " + type);
            }
            assertTrue(!String.valueOf(held).contains(SeqVocab.NS), name);
        });
    }

    @Test
    void offAgainHoldsTheSameObjects() {
        Map<String, Object> first = registries();
        SeqTerms.setEnabled(true);
        Map<String, Object> on = registries();
        assertEquals(first.keySet(), on.keySet());
        List<String> replaced = new ArrayList<>();
        on.forEach((name, held) -> {
            if (!java.util.Objects.equals(held, first.get(name))) {
                replaced.add(name.split(" ")[0]);
            }
        });
        // So that the comparison below compares something: 5 readers, 2 query syntaxes, 13 + 5 + 8 writers, ...
        assertEquals(Set.of("read", "write", "stream", "query", "functions", "property", "describe"), Set.copyOf(replaced));
        for (int i = 0; i < 3; i++) {
            SeqTerms.setEnabled(false);
            Map<String, Object> off = registries();
            first.forEach((name, held) -> {
                assertEquals(held, off.get(name), name);
                if (held != null && !(held instanceof String) && !(held instanceof java.util.Collection)) {
                    assertSame(held, off.get(name), name);
                }
            });
            SeqTerms.setEnabled(true);
        }
    }

    /** Another program's describe handlers stay where they were, and Jena's goes back to its place among them. */
    @Test
    void describeHandlersKeepTheirOrder() {
        DescribeHandlerRegistry registry = DescribeHandlerRegistry.get();
        List<DescribeHandlerFactory> jenas = Iter.toList(registry.handlers());
        DescribeHandlerFactory front = () -> null;
        try {
            registry.add(front);
            SeqTerms.setEnabled(true);
            List<DescribeHandlerFactory> on = Iter.toList(registry.handlers());
            assertEquals(2, on.size());
            assertSame(front, on.get(0));
            assertNotSame(jenas.get(0), on.get(1));
            SeqTerms.setEnabled(false);
            assertEquals(List.of(front, jenas.get(0)), Iter.toList(registry.handlers()));
        } finally {
            registry.remove(front);
        }
    }

    /** A store's own function registry follows the switch as well, for a dataset that was open before it changed. */
    @Test
    void aStoresFunctionsFollowTheSwitch() throws Exception {
        RdfArrayStores stores = new RdfArrayStores(dir);
        try {
            Dataset ds = org.apache.jena.query.DatasetFactory.wrap(stores.dataset("<urn:s> <urn:p> 1 .", Lang.TURTLE));
            String q = "ASK { ?s ?p ?o FILTER(! <" + SeqVocab.IS + ">(?o)) }";
            for (boolean on : new boolean[] {false, true, false, true}) {
                SeqTerms.setEnabled(on);
                try (QueryExecution qe = QueryExecution.dataset(ds).query(q).build()) {
                    assertEquals(on, qe.execAsk(), "rdf-array " + on); // off: an unknown function, an error, no row
                }
            }
        } finally {
            stores.closeAll();
        }
    }
}
