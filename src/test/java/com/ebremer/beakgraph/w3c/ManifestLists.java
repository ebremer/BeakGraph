package com.ebremer.beakgraph.w3c;

import java.nio.file.Path;
import java.util.Iterator;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.rdf.model.RDFList;
import org.apache.jena.rdf.model.RDFNode;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.LangBuilder;
import org.apache.jena.riot.RDFParser;
import org.apache.jena.riot.RDFParserRegistry;
import org.apache.jena.riot.lang.RiotParsers;

/**
 * Test manifests and their lists ({@code mf:entries}, {@code mf:include}). Under rdf-array a
 * Turtle collection is one sequence term, which stock Jena's Model API refuses (STOCKJENA.md §3).
 * A manifest is therefore read with stock Jena's own Turtle parser, whatever the switch says, so
 * its collections are {@code rdf:first}/{@code rdf:rest} lists.
 */
public final class ManifestLists {

    /** Turtle read by stock Jena's parser: a language of the tests' own, which the switch does not touch. */
    private static final Lang STOCK_TURTLE =
            LangBuilder.create("BeakGraph-Test-Manifest", "text/x-beakgraph-test-manifest").build();

    static {
        RDFParserRegistry.registerLangTriples(STOCK_TURTLE, RiotParsers.factoryTTL);
    }

    private ManifestLists() {}

    /** The manifest at {@code path}, a Turtle document whose base is its own {@code file:} IRI. */
    public static Model load(Path path) {
        Model m = ModelFactory.createDefaultModel();
        RDFParser.source(path).base(path.toUri().toString()).forceLang(STOCK_TURTLE).parse(m);
        return m;
    }

    public static Iterator<RDFNode> members(RDFNode list) {
        return list.as(RDFList.class).iterator();
    }
}
