package com.ebremer.beakgraph.rdfarray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.jena.query.Query;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.query.QueryParseException;
import org.apache.jena.query.Syntax;
import org.apache.jena.sparql.lang.arq.ParserARQ;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** SPARQL-array made into stock SPARQL ({@link SparqlArrayRewriter}), and the parser around it. */
@Isolated
class SparqlArrayRewriterTest {

    private static final String P = "PREFIX : <http://ex.org/> PREFIX apf: <http://jena.apache.org/ARQ/property#> ";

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

    private static String rewrite(String q) {
        return SparqlArrayRewriter.rewrite(q, iri -> iri.equals(SeqVocab.MATCH) || iri.equals(SeqVocab.MEMBERS)
                || iri.startsWith("http://jena.apache.org/ARQ/"));
    }

    private static Query parse(String q) {
        return QueryFactory.create(P + q);
    }

    @Test
    void aQueryWithoutArraysIsLeftAsItIsWritten() {
        for (String q : List.of(
                "SELECT * { ?s ?p ?o FILTER(?o IN (1, 2) || ?o NOT IN (3)) }",
                "SELECT ?x { VALUES (?x ?y) { (1 2) (UNDEF 3) } }",
                "SELECT ?s (COUNT(DISTINCT ?o) AS ?n) { ?s ?p ?o } GROUP BY ?s HAVING (COUNT(*) > 1) ORDER BY DESC(?n) LIMIT 3",
                "SELECT (GROUP_CONCAT(?x ; SEPARATOR=\", (\") AS ?y) { ?s :p|^:q/(:r+)* ?x ; a :C . # ( not a sequence )\n }",
                "SELECT * { ?s apf:splitIRI ( ?ns ?ln ) . ( ?a ?b ) apf:concat ?c }",
                "SELECT * { ?s !(:p|^:q) ?o ; :r{2,3} [ :t ?u ] . << ?a :b ?c ~ ?r >> :d 1 {| :e 2 |} }",
                "SELECT * { ?s ?p ?o BIND(IF(EXISTS { ?s :q ?z }, 1, 2) AS ?e) LET (?x := ?o + 1) NOT EXISTS { ?s :n ?m } }",
                "ASK { ?x :p \"( 1 ... 2 )\" , '''a ' ( b''' , <http://ex.org/a(1)> }",
                "SELECT * { ?s ?p ?o FILTER(?s<?o && ?o>3) }")) {
            assertNull(rewrite(P + q), q);
        }
    }

    /** Only the collection changes; the rest, comments and line ends too, stays where it was. */
    @Test
    void theRestOfTheQueryIsKept() {
        String out = rewrite(P + "SELECT ?x # one\n{ ?s :p ( 1 ?x ) ; :q 2 . # two\n  ?s :r 3 }");
        assertTrue(out.contains("SELECT ?x # one\n{ ?s :p _:bgn1 ; :q 2 . _:bgn1 <" + SeqVocab.MATCH + "> ("), out);
        assertTrue(out.endsWith(" . # two\n  ?s :r 3 }"), out);
    }

    @Test
    void whichParenthesesAreSequences() {
        for (String q : List.of(
                "SELECT * { ?s :p () }",
                "SELECT * { ?s :p ( :a ( undef ... ) ...?rest ) , ( 1 ) }",
                "SELECT * { [ :p ( 1 ) ] :q [ :r ( 2 ) ] }",
                "SELECT * { ?s :p/:q ( ?x ) }",
                "SELECT * { ?s :p ( [ :q ( ?x ) ] <<( :s :p ?o )>> << :a :b :c >> << :a :b ?d ~ ?r >> ) }",
                "SELECT * { ?s :p ?o FILTER NOT EXISTS { ?s :q ( ?o ... ) } }",
                "SELECT * { { SELECT * { ?s :p ( ... ?x ) } ORDER BY ?x LIMIT 1 } UNION { ?s :p ?x } }",
                "SELECT * { GRAPH ?g { ?s :p ( ?x ) } OPTIONAL { ?s :q ( ?y ) } MINUS { ?s :r ( ?x ) } }",
                "ASK { ( 1 2 ) :p ?o }",
                "ASK { ( ?x ) }",
                "ASK { ( ( 1 ) [ :p ( ?x ) ] ) . ?x :q 2 }")) {
            assertNotNull(rewrite(P + q), q);
            parse(q);
        }
    }

    @Test
    void expressions() {
        for (String q : List.of(
                "SELECT (SEQLEN(?l) AS ?n) { ?s :p ?l }",
                "SELECT * { ?s :p ?l FILTER(isSEQ(?l) && SEQLEN(?l) > 2 && ?l[1] = 1 && !(3 IN ?l) && 4 NOT IN ?l[2...]) }",
                "SELECT * { BIND(SEQ(1, undef, SEQ(), ?x + 1)[2...SEQLEN(?y) - 1] AS ?z) BIND(?z[...?n] AS ?w) BIND(?z[1...?n] AS ?v) }",
                "SELECT (COUNT(*) AS ?n) { ?s :p ?l } GROUP BY (?l[1] AS ?k) HAVING (SEQLEN(SAMPLE(?l)) = 1) ORDER BY ?k",
                "SELECT * { ?s :p ?l UNNEST(?l AS ?x AT ?i) UNNEST(SEQ(:a, ?x) AS ?y) FILTER(?i > 1) }")) {
            assertNotNull(rewrite(P + q), q);
            parse(q);
        }
    }

    @Test
    void whatIsWrittenWrongIsAnError() {
        for (String q : List.of(
                "CONSTRUCT { ?s :p ( ?a ... ) } WHERE { ?s :p ?a }",
                "SELECT * { ?s :p ?o BIND(?o[...] AS ?x) }",
                "SELECT * { ?s :p ?o BIND(?o[2:4] AS ?x) }",
                "SELECT * { ?s :p ?seq UNNEST(?seq ?x) }",
                "SELECT * { ?s :p ?seq UNNEST(?seq AS :x) }",
                "SELECT * { ?s :p ( 1 }",
                "SELECT * { ?s :p undef }",
                "SELECT * { ?s :p ... }",
                "CONSTRUCT { ?s :p ( ?n ) } { ?s :p ?n } GROUP BY ?n")) {
            assertThrows(QueryParseException.class, () -> parse(q), q);
        }
        QueryParseException e = assertThrows(QueryParseException.class,
                () -> QueryFactory.create("SELECT *\n{ ?s ?p ?o\n  UNNEST(?o ?x) }"));
        assertEquals(3, e.getLine(), e.getMessage());
    }

    @Test
    void selectStarDoesNotShowWhatTheRewriteAdded() {
        assertEquals(List.of("s", "l", "x", "i", "y"),
                parse("SELECT * { ?s :p ?l UNNEST(?l AS ?x AT ?i) UNNEST(?x AS ?y) }").getResultVars());
        assertEquals(List.of("s", "x"), parse("SELECT * { ?s :p ( ?x [] ... ) }").getResultVars());
        assertEquals(List.of("l", "x"), parse("SELECT * { { SELECT * { ?s :p ?l UNNEST(?l AS ?x) } } }").getResultVars()
                .stream().filter(v -> !v.equals("s")).toList());
    }

    /** Printed, a rewritten query is stock SPARQL that reads back as the same query. */
    @Test
    void aPrintedQueryReadsBack() {
        for (String q : List.of(
                "SELECT * { ?s :p ( ?a ... ( undef ?b ) ...?rest ) ; :q () . UNNEST(?rest AS ?m AT ?i) UNNEST(?m AS ?n) }",
                "SELECT ?x { ?s :p ( ?x ) FILTER(?x IN ?l && SEQ(1, undef, ?x)[1] = 2) } ORDER BY ?x",
                "CONSTRUCT { ?s :q ( undef ?c ( _:b ) ) . _:b :r ?s } WHERE { ?s :p ?c }")) {
            Query q1 = parse(q);
            assertEquals(q1, QueryFactory.create(q1.serialize()), q1.serialize());
        }
    }

    @Test
    void theSwitchPutsJenasParserBack() {
        assertTrue(SparqlArray.registered(Syntax.syntaxARQ) && SparqlArray.registered(Syntax.syntaxSPARQL_12));
        String list = "SELECT * { ?s <http://ex.org/p> ( 1 ) }";
        assertTrue(QueryFactory.create(list).serialize().contains(SeqVocab.MATCH));
        assertTrue(QueryFactory.create(list, Syntax.syntaxSPARQL_12).serialize().contains(SeqVocab.MATCH));
        SeqTerms.setEnabled(false);
        assertFalse(SparqlArray.registered(Syntax.syntaxARQ) || SparqlArray.registered(Syntax.syntaxSPARQL_12));
        assertFalse(QueryFactory.create(list).serialize().contains(SeqVocab.MATCH), "a list again");
        assertTrue(ParserSparqlArray.holdsList(QueryFactory.create(list)));
        assertThrows(QueryParseException.class, () -> parse("SELECT * { ?s :p ( 1 ... ) }"));
    }

    /**
     * Every query of the vendored suites (and under {@code -Dbeakgraph.test.queries}): one stock Jena reads, the
     * rewriter reads; a collection in it is found; and one that has nothing of SPARQL-array's is not touched.
     */
    @Test
    void readsWhatJenaReads() throws Exception {
        List<Path> roots = new ArrayList<>(List.of(Path.of("src/test/resources")));
        String more = System.getProperty("beakgraph.test.queries");
        if (more != null) {
            roots.add(Path.of(more));
        }
        List<String> problems = new ArrayList<>();
        int read = 0;
        int rewritten = 0;
        for (Path root : roots) {
            List<Path> files;
            try (Stream<Path> s = Files.walk(root)) {
                files = s.filter(f -> f.toString().matches(".*\\.(rq|arq)$")).sorted().toList();
            }
            for (Path f : files) {
                String text;
                try {
                    text = Files.readString(f);
                } catch (java.nio.charset.MalformedInputException e) {
                    continue;       // a test of bad UTF-8
                }
                Query stock;
                try {
                    Query q = new Query();
                    q.setBase(org.apache.jena.irix.IRIx.create("http://ex.org/base/"));
                    stock = new ParserARQ().parse(q, text);
                } catch (RuntimeException e) {
                    stock = null;
                }
                String out;
                try {
                    out = SparqlArrayRewriter.rewrite(text, iri -> org.apache.jena.sparql.pfunction.PropertyFunctionRegistry.get().manages(iri));
                } catch (SparqlArrayRewriter.NotUnderstood | QueryParseException e) {
                    if (stock != null) {
                        problems.add("not read: " + f);
                    }
                    continue;
                }
                read++;
                rewritten += out == null ? 0 : 1;
                if (stock != null && out == null && ParserSparqlArray.holdsList(stock) && !text.matches("(?s).*(ARQ/(list|property)#|java:).*")) {
                    problems.add("collection missed: " + f);
                }
                if (stock != null && out != null && !ParserSparqlArray.holdsList(stock) && !text.matches("(?s).*\\(\\s*\\).*")) {
                    problems.add("rewritten, and Jena reads no collection in it: " + f);
                }
            }
        }
        System.out.println("SparqlArrayRewriterTest: " + read + " queries read, " + rewritten + " rewritten");
        assertTrue(read > 500, read + " queries");
        assertEquals(List.of(), problems);
    }
}
