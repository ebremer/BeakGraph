package com.ebremer.beakgraph.rdfarray;

import com.ebremer.beakgraph.core.lib.InitBeakGraph;
import com.ebremer.beakgraph.rdfarray.results.RowSetReaderJSONStreaming;
import com.ebremer.beakgraph.rdfarray.results.RowSetReaderTSV;
import com.ebremer.beakgraph.rdfarray.results.RowSetReaderXML;
import com.ebremer.beakgraph.rdfarray.results.RowSetWriterCSV;
import com.ebremer.beakgraph.rdfarray.results.RowSetWriterJSON;
import com.ebremer.beakgraph.rdfarray.results.RowSetWriterTSV;
import com.ebremer.beakgraph.rdfarray.results.RowSetWriterText;
import com.ebremer.beakgraph.rdfarray.results.RowSetWriterXML;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.jena.query.ResultSet;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFFormat;
import org.apache.jena.riot.RDFWriterRegistry;
import org.apache.jena.riot.RIOT;
import org.apache.jena.riot.WriterDatasetRIOTFactory;
import org.apache.jena.riot.WriterGraphRIOTFactory;
import org.apache.jena.riot.resultset.ResultSetLang;
import org.apache.jena.riot.rowset.RowSetReaderFactory;
import org.apache.jena.riot.rowset.RowSetReaderRegistry;
import org.apache.jena.riot.rowset.RowSetWriterFactory;
import org.apache.jena.riot.rowset.RowSetWriterRegistry;
import org.apache.jena.riot.system.StreamRDF;
import org.apache.jena.riot.system.StreamRDFWriter;
import org.apache.jena.riot.system.StreamRDFWriterFactory;
import org.apache.jena.riot.system.StreamTriplesOnly;
import org.apache.jena.riot.RDFLanguages;
import org.apache.jena.sparql.exec.RowSet;

/**
 * What writes RDF-array sequences (STOCKJENA.md §2.6, §2.8). While rdf-array is on, Jena's writers of Turtle,
 * TriG, N-Triples and N-Quads ({@link SeqRdfWriters}) and its writers and readers of query results
 * ({@code rdfarray.results}) are BeakGraph's; turned off, the ones they replaced are put back.
 *
 * <p>The endpoint and {@code -export} do not go through Jena's registries: {@link #stream} and {@link #write}
 * write a sequence with rdf-array off as well, since a store that holds sequences can still be opened then.
 * What holds no sequence, they write as Jena does.
 */
public final class RdfArrayWriters {

    /**
     * BeakGraph's factories and Jena's registries. In a class of their own because Jena's start-up calls
     * {@link #apply}, and these fields start Jena: they are made only once it has started, or by its start-up.
     */
    private static final class Registry {
        static final StreamRDFWriterFactory STREAM = SeqRdfWriters::stream;
        static final WriterGraphRIOTFactory GRAPH = SeqRdfWriters::graph;
        static final WriterDatasetRIOTFactory DATASET = SeqRdfWriters::dataset;

        static final Map<Lang, RowSetWriterFactory> RESULT_WRITERS = Map.of(
                ResultSetLang.RS_JSON, RowSetWriterJSON.factory,
                ResultSetLang.RS_XML, RowSetWriterXML.factory,
                ResultSetLang.RS_CSV, RowSetWriterCSV.factory,
                ResultSetLang.RS_TSV, RowSetWriterTSV.factory,
                ResultSetLang.RS_Text, RowSetWriterText.factory);

        static final Map<Lang, RowSetReaderFactory> RESULT_READERS = Map.of(
                ResultSetLang.RS_JSON, RowSetReaderJSONStreaming.factory,
                ResultSetLang.RS_XML, RowSetReaderXML.factory,
                ResultSetLang.RS_TSV, RowSetReaderTSV.factory);

        /** One entry of a registry of Jena's, and what it held before BeakGraph's factory. */
        static final class Entry<T> {
            final Supplier<T> get;
            final Consumer<T> put;
            final T ours;
            T stock;

            Entry(Supplier<T> get, Consumer<T> put, T ours) {
                this.get = get;
                this.put = put;
                this.ours = ours;
            }

            void apply(boolean on) {
                T now = get.get();
                if (on && now != ours) {
                    stock = now;
                    put.accept(ours);
                } else if (!on && now == ours) {
                    put.accept(stock);
                }
            }
        }

        static final List<Entry<?>> ENTRIES = entries();

        static List<Entry<?>> entries() {
            List<Entry<?>> all = new ArrayList<>();
            for (RDFFormat f : SeqRdfWriters.STREAMS) {
                // Jena has no getter for a stream writer's factory: stock's is its own writer of the format.
                StreamRDFWriterFactory stock = stockStream(f);
                boolean[] ours = {false};
                all.add(new Entry<StreamRDFWriterFactory>(() -> ours[0] ? STREAM : stock, x -> {
                    ours[0] = x == STREAM;
                    StreamRDFWriter.register(f, x);
                }, STREAM));
            }
            for (RDFFormat f : SeqRdfWriters.GRAPHS) {
                all.add(new Entry<>(() -> RDFWriterRegistry.getWriterGraphFactory(f), x -> RDFWriterRegistry.register(f, x), GRAPH));
            }
            for (RDFFormat f : SeqRdfWriters.DATASETS) {
                WriterDatasetRIOTFactory had = RDFWriterRegistry.getWriterDatasetFactory(f);
                if (had != null) { // Jena 6.4.0 registers no dataset writer for TRIG_LONG.
                    all.add(new Entry<>(() -> RDFWriterRegistry.getWriterDatasetFactory(f), x -> RDFWriterRegistry.register(f, x), DATASET));
                }
            }
            RESULT_WRITERS.forEach((lang, ours) -> all.add(new Entry<>(() -> RowSetWriterRegistry.getFactory(lang),
                    x -> RowSetWriterRegistry.register(lang, x), ours)));
            RESULT_READERS.forEach((lang, ours) -> all.add(new Entry<>(() -> RowSetReaderRegistry.getFactory(lang),
                    x -> RowSetReaderRegistry.register(lang, x), ours)));
            return all;
        }

        /** What Jena 6.4.0 registers for {@code format} ({@code StreamRDFWriter}'s static initializer). */
        static StreamRDFWriterFactory stockStream(RDFFormat format) {
            if (format.equals(RDFFormat.TURTLE_BLOCKS) || format.equals(RDFFormat.TRIG_BLOCKS)) {
                return (out, f, context) -> new org.apache.jena.riot.writer.WriterStreamRDFBlocks(out, context);
            }
            if (format.equals(RDFFormat.TURTLE_FLAT) || format.equals(RDFFormat.TRIG_FLAT)) {
                return (out, f, context) -> new org.apache.jena.riot.writer.WriterStreamRDFFlat(out, context);
            }
            var chars = format.equals(RDFFormat.NTRIPLES_ASCII) || format.equals(RDFFormat.NQUADS_ASCII)
                    ? org.apache.jena.atlas.lib.CharSpace.ASCII : org.apache.jena.atlas.lib.CharSpace.UTF8;
            return (out, f, context) -> new org.apache.jena.riot.writer.WriterStreamRDFPlain(
                    org.apache.jena.atlas.io.IO.wrapUTF8(out), chars);
        }
    }

    private static boolean applied;

    private RdfArrayWriters() {}

    /** Registers BeakGraph's writers, and its readers of results ({@code on}), or puts back the ones they replaced. */
    public static void apply(boolean on) {
        InitBeakGraph.ensureStarted(); // before the lock: Jena's start-up, on another thread, takes it
        applyStarted(on);
    }

    private static synchronized void applyStarted(boolean on) {
        if (!on && !applied) {
            return;
        }
        applied = true;
        RowSetWriterRegistry.init();
        RowSetReaderRegistry.init();
        Registry.ENTRIES.forEach(e -> e.apply(on));
    }

    /** Whether BeakGraph's writers are the ones registered, for {@code format} and for {@code results}. */
    public static boolean registered(RDFFormat format, Lang results) {
        return RDFWriterRegistry.getWriterGraphFactory(format) == Registry.GRAPH
                && RowSetWriterRegistry.getFactory(results) == Registry.RESULT_WRITERS.get(results);
    }

    /** As {@link StreamRDFWriter#getWriterStream(OutputStream, RDFFormat)}, and it writes sequences whatever the switch says. */
    public static StreamRDF stream(OutputStream out, RDFFormat format) {
        InitBeakGraph.ensureStarted();
        StreamRDF stream = SeqRdfWriters.stream(out, format, RIOT.getContext().copy());
        return RDFLanguages.isQuads(format.getLang()) ? stream : StreamTriplesOnly.exceptionOnQuads(stream);
    }

    /** Writes a SELECT's rows as {@code lang} (JSON, XML, CSV, TSV), sequences included whatever the switch says. */
    public static void write(OutputStream out, ResultSet rows, Lang lang) {
        InitBeakGraph.ensureStarted();
        Registry.RESULT_WRITERS.get(lang).create(lang).write(out, RowSet.adapt(rows), null);
    }
}
