package com.ebremer.beakgraph.rdfarray;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.io.ByteArrayOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.jena.graph.Node;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.query.ResultSet;
import org.apache.jena.query.Syntax;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFFormat;
import org.apache.jena.riot.RDFParser;
import org.apache.jena.riot.resultset.ResultSetLang;
import org.apache.jena.sparql.core.describe.DescribeHandler;
import org.apache.jena.sparql.core.describe.DescribeHandlerRegistry;
import org.apache.jena.sparql.exec.RowSetStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Whatever a program touches first, rdf-array is registered whole. Jena's start-up calls BeakGraph's classes
 * back, so one whose own fields start Jena was asked to register before it had them: GraphAnswers registered a
 * null handler for DESCRIBE. Each entry point is the first thing a JVM of its own does, the switch on and off.
 *
 * <p>Those that begin in BeakGraph are then raced against a thread that sets the switch, and one that starts Jena.
 * The others begin in a class of Jena's, and two threads that do so may deadlock in Jena alone: one in
 * {@code Var}'s initializer waits for Jena's start-up, which another runs and which waits for {@code Var}.
 */
class FirstTouchTest {

    private static final Map<String, Runnable> TOUCHES = new TreeMap<>(Map.of(
            "setEnabled", () -> SeqTerms.setEnabled(true),
            "sequence", () -> SeqTerms.create(SeqTerms.UNDEF),
            "query", () -> QueryFactory.create("SELECT * { ?s ?p ?o }"),
            "parse", () -> RDFParser.fromString("<urn:a> <urn:b> 1 .", Lang.TURTLE).toGraph(),
            "describe", () -> GraphAnswers.selectOf(QueryFactory.create("DESCRIBE <urn:a>")),
            "describeRegistry", GraphAnswers::registered,
            "stream", () -> RdfArrayWriters.stream(new ByteArrayOutputStream(), RDFFormat.NTRIPLES),
            "results", () -> RdfArrayWriters.write(new ByteArrayOutputStream(),
                    ResultSet.adapt(RowSetStream.create(List.of(), List.<org.apache.jena.sparql.engine.binding.Binding>of().iterator())),
                    ResultSetLang.RS_JSON),
            "writers", () -> RdfArrayWriters.apply(true),
            "formatter", () -> new SeqFormatter(new org.apache.jena.riot.out.NodeFormatterNT())));

    /** The touches whose first class is BeakGraph's. */
    private static final List<String> OURS = List.of("setEnabled", "sequence", "describeRegistry", "stream", "writers");

    @TempDir
    Path dir;

    /** In the JVM of its own: the touch, then the whole of rdf-array on, off, and on again. */
    public static void main(String[] args) throws Exception {
        Runnable touch = TOUCHES.get(args[0]);
        if (!args[1].equals("alone")) {
            Thread other = new Thread(args[1].equals("jena") ? () -> org.apache.jena.sys.JenaSystem.init() : () -> SeqTerms.setEnabled(true));
            other.start();
            touch.run();
            other.join();
        } else {
            touch.run();
        }
        org.apache.jena.sys.JenaSystem.init(); // not every touch starts Jena, and nothing is registered before it
        boolean property = Boolean.getBoolean("jena.rdfarray");
        if (property) {
            check(true);
        }
        for (boolean on : new boolean[] {true, false, true}) {
            SeqTerms.setEnabled(on);
            check(on);
        }
        Node n = RDFParser.fromString("<urn:a> <urn:b> ( 1 ) .", Lang.TURTLE).toGraph().find().next().getObject();
        if (!SeqTerms.isSeq(n)) {
            throw new IllegalStateException("no sequence: " + n);
        }
    }

    private static void check(boolean on) {
        String state = "readers " + RdfArrayReaders.registered(Lang.TURTLE) + ", queries " + SparqlArray.registered(Syntax.syntaxARQ)
                + ", writers " + RdfArrayWriters.registered(RDFFormat.TURTLE_PRETTY, ResultSetLang.RS_JSON)
                + ", describe " + GraphAnswers.registered();
        if (!state.replace(Boolean.toString(on), "").matches("readers , queries , writers , describe ")) {
            throw new IllegalStateException("rdf-array " + on + ": " + state);
        }
        List<DescribeHandler> handlers = DescribeHandlerRegistry.get().newHandlerList();
        if (handlers.size() != 1 || handlers.get(0) == null) {
            throw new IllegalStateException("describe handlers " + handlers);
        }
    }

    @Test
    void everyEntryPointMayBeTheFirst() throws Exception {
        Map<String, Future<String>> runs = new TreeMap<>();
        ExecutorService four = Executors.newFixedThreadPool(4);
        try {
            for (String touch : TOUCHES.keySet()) {
                for (String how : OURS.contains(touch) ? List.of("alone", "switch", "jena") : List.of("alone")) {
                    for (String property : List.of("true", "false")) {
                        runs.put(touch + " " + how + " " + property, four.submit(() -> run(touch, how, property)));
                    }
                }
            }
            for (Map.Entry<String, Future<String>> e : runs.entrySet()) {
                assertEquals("", e.getValue().get(), e.getKey());
            }
        } finally {
            four.shutdownNow();
        }
        assertEquals(40, runs.size());
    }

    /** What went wrong in a JVM of its own; nothing, the empty string. */
    private String run(String touch, String how, String property) throws Exception {
        Path log = dir.resolve(touch + how + property + ".log");
        List<String> command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Djena.rdfarray=" + property, "-cp", System.getProperty("java.class.path"),
                FirstTouchTest.class.getName(), touch, how));
        Process jvm = new ProcessBuilder(command).directory(dir.toFile()).redirectErrorStream(true)
                .redirectOutput(log.toFile()).start();
        if (!jvm.waitFor(60, TimeUnit.SECONDS)) {
            jvm.destroyForcibly().waitFor();
            return "it does not end: a deadlock";
        }
        return jvm.exitValue() == 0 ? "" : Files.readString(log);
    }
}
