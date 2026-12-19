package com.ebremer.beakgraph.core.fuseki;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ebremer.beakgraph.SeqIso;
import com.ebremer.beakgraph.cmdline.Parameters;
import com.ebremer.beakgraph.hdf5.writers.HDF5Writer;
import java.io.ByteArrayInputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import org.apache.jena.query.Dataset;
import org.apache.jena.query.DatasetFactory;
import org.apache.jena.query.ResultSetFactory;
import org.apache.jena.query.ResultSetRewindable;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFDataMgr;
import org.apache.jena.riot.ResultSetMgr;
import org.apache.jena.riot.resultset.ResultSetLang;
import org.apache.jena.sparql.resultset.ResultsCompare;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * rdf-array: what the endpoint writes for sequences and empty slots in each results format
 * (rdf-array.md, "SPARQL results"), checked against rdf-tests-contrib's results files. The suite's own
 * results tests only read those files, so they never checked what the endpoint writes.
 */
class SPARQLEndPointSequenceResultsTest {

    private static final Path SUITE = Path.of("src/test/resources/rdf-array/rdf-tests-contrib/sparql");
    // The suite's two data sets share subjects, so each is a named graph of one store.
    private static final String SEQUENCES =
            "PREFIX : <http://example/> SELECT ?s ?seq { GRAPH <urn:g:sequences> { ?s :p ?seq } } ORDER BY ?s";
    private static final String SLOTS =
            "PREFIX : <http://example/> SELECT ?s ?v { GRAPH <urn:g:slots> { ?s :p ?v } } ORDER BY ?s";

    @TempDir
    static Path dir;
    private static SPARQLEndPoint endpoint;
    private static String base;
    private static final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

    @BeforeAll
    static void startEndpoint() throws Exception {
        Dataset data = DatasetFactory.create();
        data.addNamedModel("urn:g:sequences", RDFDataMgr.loadModel(SUITE.resolve("eval/data.ttl").toString()));
        data.addNamedModel("urn:g:slots", RDFDataMgr.loadModel(SUITE.resolve("eval/data-undef.ttl").toString()));
        Path trig = dir.resolve("suite.trig");
        try (OutputStream out = Files.newOutputStream(trig)) {
            RDFDataMgr.write(out, data, Lang.TRIG);
        }
        Path h5 = dir.resolve("suite.h5");
        HDF5Writer.Builder().setSource(trig.toFile()).setDestination(h5.toFile())
                .setSpatial(false).setFeatures(false).build().write();
        int port;
        try (ServerSocket s = new ServerSocket(0)) {
            port = s.getLocalPort();
        }
        Parameters params = new Parameters();
        params.sparqlendpoint = h5.toFile();
        params.port = port;
        endpoint = SPARQLEndPoint.getSPARQLEndPoint(params);
        base = "http://localhost:" + port + "/";
    }

    @AfterAll
    static void stopEndpoint() {
        if (endpoint != null) endpoint.shutdown();
    }

    private static HttpResponse<String> query(String query, String accept) throws Exception {
        HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(base + "rdf?query="
                        + URLEncoder.encode(query, StandardCharsets.UTF_8))).timeout(Duration.ofSeconds(60))
                .header("Accept", accept).GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, r.statusCode(), r.body());
        return r;
    }

    private static String contentType(HttpResponse<?> r) {
        return r.headers().firstValue("Content-Type").orElse("");
    }

    private static ResultSetRewindable read(String text, Lang lang) {
        return ResultSetFactory.copyResults(ResultSetMgr.read(new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)), lang));
    }

    private static ResultSetRewindable suiteFile(String name, Lang lang) throws Exception {
        return read(Files.readString(SUITE.resolve("results").resolve(name)), lang);
    }

    private static void sameTerms(ResultSetRewindable expected, ResultSetRewindable actual, String what) {
        expected.reset();
        actual.reset();
        assertTrue(ResultsCompare.equalsByTermAndOrder(SeqIso.results(expected), SeqIso.results(actual)), what);
    }

    @Test
    void jsonIsTheSuitesTerms() throws Exception {
        HttpResponse<String> r = query(SEQUENCES, "application/sparql-results+json");
        assertTrue(contentType(r).startsWith("application/sparql-results+json"), contentType(r));
        sameTerms(suiteFile("sequences.srj", ResultSetLang.RS_JSON), read(r.body(), ResultSetLang.RS_JSON), r.body());
        HttpResponse<String> slots = query(SLOTS, "application/sparql-results+json");
        assertTrue(slots.body().contains("{ \"type\": \"undef\" }"), "a slot is {\"type\": \"undef\"}: " + slots.body());
        sameTerms(suiteFile("undef-values.srj", ResultSetLang.RS_JSON), read(slots.body(), ResultSetLang.RS_JSON), slots.body());
    }

    @Test
    void xmlIsTheSuitesTerms() throws Exception {
        HttpResponse<String> r = query(SEQUENCES, "application/sparql-results+xml");
        assertTrue(contentType(r).startsWith("application/sparql-results+xml"), contentType(r));
        sameTerms(suiteFile("sequences.srx", ResultSetLang.RS_XML), read(r.body(), ResultSetLang.RS_XML), r.body());
        HttpResponse<String> slots = query(SLOTS, "application/sparql-results+xml");
        assertTrue(slots.body().contains("<unbound>"), "a slot is <unbound>: " + slots.body());
        sameTerms(suiteFile("undef-values.srx", ResultSetLang.RS_XML), read(slots.body(), ResultSetLang.RS_XML), slots.body());
    }

    @Test
    void csvIsTheSuitesSpelling() throws Exception {
        HttpResponse<String> r = query(SEQUENCES, "text/csv");
        assertTrue(contentType(r).startsWith("text/csv"), contentType(r));
        String expected = Files.readString(SUITE.resolve("results/sequences.csv")).replace("\r\n", "\n");
        assertEquals(expected, r.body().replace("\r\n", "\n"), "one cell per sequence, as results/sequences.csv");
        // The spec has no CSV spelling for a slot: undef, as in Turtle.
        assertEquals(String.join("\n",
                "s,v",
                "http://example/x,\"(\"\"1\"\" undef \"\"3\"\")\"",
                "http://example/y,\"(\"\"1\"\" \"\"2\"\" \"\"3\"\")\"",
                "http://example/z,(undef undef)", ""),
                query(SLOTS, "text/csv").body().replace("\r\n", "\n"));
    }

    @Test
    void tsvIsTheTurtleSpelling() throws Exception {
        HttpResponse<String> r = query(SEQUENCES, "text/tab-separated-values");
        assertTrue(contentType(r).startsWith("text/tab-separated-values"), "TSV was answered as XML before: " + contentType(r));
        assertTrue(r.body().contains("<http://example/y>\t( <http://example/a> ( <http://example/b> <http://example/c> ) )"), r.body());
        sameTerms(suiteFile("sequences.tsv", ResultSetLang.RS_TSV), read(r.body(), ResultSetLang.RS_TSV), r.body());
        HttpResponse<String> slots = query(SLOTS, "text/tab-separated-values");
        assertTrue(slots.body().replace("\r\n", "\n").contains("<http://example/x>\t( 1 undef 3 )\n"), slots.body());
        sameTerms(suiteFile("undef-values.srj", ResultSetLang.RS_JSON), read(slots.body(), ResultSetLang.RS_TSV), slots.body());
        HttpResponse<String> ask = query("ASK { }", "text/tab-separated-values");
        assertTrue(contentType(ask).startsWith("text/tab-separated-values"), contentType(ask));
        assertTrue(ask.body().contains("true"), ask.body());
    }

    private static final String IN = "PREFIX : <http://example/> ";

    @Test
    void constructAndDescribeGiveSequences() throws Exception {
        String construct = IN + "CONSTRUCT { ?s :r ( ?c ?b ?a ) } { GRAPH <urn:g:slots> { ?s :p ( ?a ?b ?c ) } }";
        String nt = query(construct, "application/n-triples").body();
        assertTrue(nt.contains("<http://example/x> <http://example/r> "
                + "( \"3\"^^<http://www.w3.org/2001/XMLSchema#integer> undef \"1\"^^<http://www.w3.org/2001/XMLSchema#integer> ) ."), nt);
        assertTrue(query(construct, "text/turtle").body().contains("( 3 undef 1 )"));
        String described = query(IN + "DESCRIBE :y", "text/turtle").body();
        assertTrue(described.contains("( :a ( :b :c ) )"), described);
        assertTrue(described.contains("( 1 2 3 )"), described);
    }

    /** JSON-LD and RDF/XML have no sequence: refused with the reason, not answered wrong. */
    @Test
    void wholeDocumentFormatsRefuseSequences() throws Exception {
        for (String q : new String[] {IN + "DESCRIBE :y", IN + "CONSTRUCT { :a :b ( 1 ) } {}"}) {
            for (String accept : new String[] {"application/ld+json", "application/rdf+xml"}) {
                HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(base + "rdf?query="
                                + URLEncoder.encode(q, StandardCharsets.UTF_8))).timeout(Duration.ofSeconds(60))
                        .header("Accept", accept).GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                assertEquals(400, r.statusCode(), q + " " + accept + " " + r.body());
            }
        }
    }

    @Test
    void responseFormatNamesTsv() {
        org.apache.jena.query.Query select = org.apache.jena.query.QueryFactory.create(SEQUENCES);
        assertEquals("tsv", BGSparqlService.responseFormat(select, "text/tab-separated-values"));
        assertEquals("csv", BGSparqlService.responseFormat(select, "text/csv"));
        assertEquals("json", BGSparqlService.responseFormat(select, "application/sparql-results+json,*/*;q=0.9"));
        assertEquals("xml", BGSparqlService.responseFormat(select, "*/*"));
    }
}
