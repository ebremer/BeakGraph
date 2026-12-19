package com.ebremer.beakgraph.rdfarray;

import java.util.HashMap;
import java.util.Map;
import org.apache.jena.query.Syntax;
import org.apache.jena.sparql.function.FunctionRegistry;
import org.apache.jena.sparql.lang.SPARQLParser;
import org.apache.jena.sparql.lang.SPARQLParserFactory;
import org.apache.jena.sparql.lang.SPARQLParserRegistry;
import org.apache.jena.sparql.pfunction.PropertyFunctionRegistry;

/**
 * SPARQL-array on stock Jena (STOCKJENA.md §2.3, §2.8). While rdf-array is on, ARQ's and SPARQL 1.2's parsers
 * are {@link ParserSparqlArray} around the ones they were, and the functions and property functions a rewrite
 * calls are registered. Turned off, the parsers they were are put back and the functions removed: a query is
 * then read by stock Jena. Its handler for DESCRIBE is {@link GraphAnswers}' while rdf-array is on. SPARQL Update is not rewritten; BeakGraph stores are read-only.
 */
public final class SparqlArray {

    private static final Map<Syntax, SPARQLParserFactory> replaced = new HashMap<>();

    private SparqlArray() {}

    /** Registers SPARQL-array ({@code on}), or puts back what it replaced. */
    public static synchronized void apply(boolean on) {
        GraphAnswers.apply(on);
        if (on) {
            SeqFunctions.register(FunctionRegistry.get());
            SequencePatterns.register(PropertyFunctionRegistry.get());
            for (Syntax syntax : new Syntax[] {Syntax.syntaxARQ, Syntax.syntaxSPARQL_12}) {
                SPARQLParserFactory current = SPARQLParserRegistry.findFactory(syntax);
                if (!(current instanceof Factory)) {
                    replaced.put(syntax, current);
                    SPARQLParserRegistry.addFactory(syntax, new Factory(syntax, current));
                }
            }
            return;
        }
        replaced.forEach((syntax, factory) -> {
            if (SPARQLParserRegistry.findFactory(syntax) instanceof Factory) {
                SPARQLParserRegistry.addFactory(syntax, factory);
            }
        });
        replaced.clear();
        SeqFunctions.remove(FunctionRegistry.get());
        SequencePatterns.remove(PropertyFunctionRegistry.get());
    }

    /** Whether BeakGraph's parser is the one registered for {@code syntax}. */
    public static boolean registered(Syntax syntax) {
        return SPARQLParserRegistry.findFactory(syntax) instanceof Factory;
    }

    private record Factory(Syntax syntax, SPARQLParserFactory stock) implements SPARQLParserFactory {
        @Override
        public boolean accept(Syntax s) {
            return syntax.equals(s);
        }

        @Override
        public SPARQLParser create(Syntax s) {
            return new ParserSparqlArray(stock.create(s));
        }
    }
}
