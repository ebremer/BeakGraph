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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 *   SPDX-License-Identifier: Apache-2.0
 */

/*
 * Changed for BeakGraph (STOCKJENA.md §2.6): the graph and dataset writers are adapted from Apache Jena 6.4.0's
 * org.apache.jena.riot.writer.TurtleWriter, TriGWriter and their kin.
 */

package com.ebremer.beakgraph.rdfarray;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import org.apache.jena.atlas.io.IO;
import org.apache.jena.atlas.io.IndentedWriter;
import org.apache.jena.atlas.iterator.Iter;
import org.apache.jena.atlas.lib.CharSpace;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.Triple;
import org.apache.jena.riot.RDFFormat;
import org.apache.jena.riot.RIOT;
import org.apache.jena.riot.WriterDatasetRIOT;
import org.apache.jena.riot.WriterGraphRIOT;
import org.apache.jena.riot.out.NodeFormatter;
import org.apache.jena.riot.out.NodeFormatterNT;
import org.apache.jena.riot.system.PrefixMap;
import org.apache.jena.riot.system.RiotLib;
import org.apache.jena.riot.system.StreamRDF;
import org.apache.jena.riot.system.StreamRDFOps;
import org.apache.jena.riot.writer.NQuadsWriter;
import org.apache.jena.riot.writer.NTriplesWriter;
import org.apache.jena.riot.writer.NTriplesWriterPretty;
import org.apache.jena.riot.writer.TriGWriterBase;
import org.apache.jena.riot.writer.TurtleShell;
import org.apache.jena.riot.writer.TurtleWriterBase;
import org.apache.jena.riot.writer.WriterConst;
import org.apache.jena.riot.writer.WriterStreamRDFBlocks;
import org.apache.jena.riot.writer.WriterStreamRDFFlat;
import org.apache.jena.riot.writer.WriterStreamRDFPlain;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.Quad;
import org.apache.jena.sparql.util.Context;

/**
 * Jena's writers of Turtle, TriG, N-Triples and N-Quads with RDF-array sequences (STOCKJENA.md §2.6). They are
 * Jena's own classes, given a formatter that spells a sequence ({@link SeqFormatter}); data without a sequence
 * is written as Jena writes it, with one exception. With rdf-array on, {@code ( ... )} reads as a sequence, so
 * the pretty writers must not abbreviate an {@code rdf:first}/{@code rdf:rest} list to it. Jena's pretty
 * writer cannot be told not to, nor to keep the label of a blank node that a sequence holds. Data with either
 * is written in the block form ({@link RDFFormat#TURTLE_BLOCKS}), which has neither problem.
 */
final class SeqRdfWriters {

    /** The formats with a stream writer here. */
    static final List<RDFFormat> STREAMS = List.of(RDFFormat.TURTLE_BLOCKS, RDFFormat.TURTLE_FLAT,
            RDFFormat.TRIG_BLOCKS, RDFFormat.TRIG_FLAT, RDFFormat.NTRIPLES_UTF8, RDFFormat.NTRIPLES_ASCII,
            RDFFormat.NQUADS_UTF8, RDFFormat.NQUADS_ASCII);

    /** The formats with a dataset writer here. */
    static final List<RDFFormat> DATASETS = List.of(RDFFormat.TRIG_PRETTY, RDFFormat.TRIG_BLOCKS,
            RDFFormat.TRIG_FLAT, RDFFormat.TRIG_LONG, RDFFormat.NQUADS_UTF8, RDFFormat.NQUADS_ASCII);

    /** The formats with a graph writer here: the datasets' too, as Jena does. */
    static final List<RDFFormat> GRAPHS;

    static {
        List<RDFFormat> all = new ArrayList<>(List.of(RDFFormat.TURTLE_PRETTY, RDFFormat.TURTLE_BLOCKS,
                RDFFormat.TURTLE_FLAT, RDFFormat.TURTLE_LONG, RDFFormat.NTRIPLES_UTF8, RDFFormat.NTRIPLES_ASCII,
                RDFFormat.NTRIPLES_PRETTY));
        all.addAll(DATASETS);
        GRAPHS = List.copyOf(all);
    }

    private SeqRdfWriters() {}

    private static boolean is(RDFFormat format, RDFFormat... any) {
        return List.of(any).contains(format);
    }

    // ---- Streams

    /** A stream writer for one of {@link #STREAMS}. */
    static StreamRDF stream(OutputStream out, RDFFormat format, Context context) {
        if (is(format, RDFFormat.TURTLE_BLOCKS, RDFFormat.TRIG_BLOCKS)) {
            return new Blocks(new IndentedWriter(out), context);
        }
        if (is(format, RDFFormat.TURTLE_FLAT, RDFFormat.TRIG_FLAT)) {
            return new Flat(new IndentedWriter(out), context);
        }
        CharSpace chars = is(format, RDFFormat.NTRIPLES_ASCII, RDFFormat.NQUADS_ASCII) ? CharSpace.ASCII : CharSpace.UTF8;
        return new WriterStreamRDFPlain(IO.wrapUTF8(out), new SeqFormatter(new NodeFormatterNT(chars)));
    }

    private static final class Blocks extends WriterStreamRDFBlocks {
        Blocks(IndentedWriter out, Context context) {
            super(out, context);
        }

        @Override
        protected void outputNode(Node n) {
            SeqFormatter.format(out, n, fmt);
        }
    }

    private static final class Flat extends WriterStreamRDFFlat {
        Flat(IndentedWriter out, Context context) {
            super(out, context);
        }

        @Override
        protected void outputNode(Node n) {
            SeqFormatter.format(out, n, fmt);
        }
    }

    // ---- Graphs

    /** A graph writer for one of {@link #GRAPHS}. */
    static WriterGraphRIOT graph(RDFFormat format) {
        if (is(format, RDFFormat.NTRIPLES_PRETTY)) {
            return new NTriplesWriterPretty() {
                @Override
                protected NodeFormatter createNodeFormatter() {
                    return new SeqFormatter(super.createNodeFormatter());
                }
            };
        }
        if (is(format, RDFFormat.NTRIPLES_UTF8, RDFFormat.NTRIPLES_ASCII)) {
            return new NTriplesWriter(is(format, RDFFormat.NTRIPLES_ASCII) ? CharSpace.ASCII : CharSpace.UTF8) {
                @Override
                protected NodeFormatter createNodeFormatter() {
                    return new SeqFormatter(super.createNodeFormatter());
                }
            };
        }
        return DATASETS.contains(format) ? RiotLib.adapter(dataset(format)) : new Turtle(format);
    }

    /** A dataset writer for one of {@link #DATASETS}. */
    static WriterDatasetRIOT dataset(RDFFormat format) {
        if (is(format, RDFFormat.NQUADS_UTF8, RDFFormat.NQUADS_ASCII)) {
            return new NQuadsWriter(is(format, RDFFormat.NQUADS_ASCII) ? CharSpace.ASCII : CharSpace.UTF8) {
                @Override
                protected NodeFormatter createNodeFormatter() {
                    return new SeqFormatter(super.createNodeFormatter());
                }
            };
        }
        return new TriG(format);
    }

    private static final class Turtle extends TurtleWriterBase {
        private final RDFFormat format;

        Turtle(RDFFormat format) {
            this.format = format;
        }

        @Override
        protected void output(IndentedWriter out, Graph graph, PrefixMap prefixes, String base, Context context) {
            if (is(format, RDFFormat.TURTLE_LONG)) {
                context.set(RIOT.symTurtleIndentStyle, "long");
            }
            if (is(format, RDFFormat.TURTLE_PRETTY, RDFFormat.TURTLE_LONG) && prettySafe(graph)) {
                new Pretty(out, prefixes, base, context).write(graph);
                return;
            }
            StreamRDF dest = is(format, RDFFormat.TURTLE_FLAT) ? new Flat(out, context) : new Blocks(out, context);
            dest.start();
            StreamRDFOps.sendGraphToStream(graph, dest, base, prefixes);
            dest.finish();
        }
    }

    private static final class TriG extends TriGWriterBase {
        private final RDFFormat format;

        TriG(RDFFormat format) {
            this.format = format;
        }

        @Override
        protected void output(IndentedWriter out, DatasetGraph dsg, PrefixMap prefixes, String base, Context context) {
            if (is(format, RDFFormat.TRIG_LONG)) {
                context.set(RIOT.symTurtleIndentStyle, "long");
            }
            if (is(format, RDFFormat.TRIG_PRETTY, RDFFormat.TRIG_LONG) && prettySafe(dsg)) {
                new Pretty(out, prefixes, base, context).write(dsg);
                return;
            }
            StreamRDF dest = is(format, RDFFormat.TRIG_FLAT) ? new Flat(out, context) : new Blocks(out, context);
            dest.start();
            StreamRDFOps.sendDatasetToStream(dsg, dest, base, prefixes);
            dest.finish();
        }
    }

    // ---- Pretty

    /** Whether Jena's pretty writer writes {@code g} so that it reads back as it is, rdf-array on: no list, no blank node in a sequence. */
    static boolean prettySafe(Graph g) {
        if (g.contains(Node.ANY, Node.ANY, WriterConst.RDF_Nil)) {
            return false;
        }
        Iterator<Triple> it = g.find();
        try {
            while (it.hasNext()) {
                Triple t = it.next();
                if (blankInSequence(t.getObject(), false) || blankInSequence(t.getSubject(), false)) {
                    return false;
                }
            }
            return true;
        } finally {
            Iter.close(it);
        }
    }

    private static boolean prettySafe(DatasetGraph dsg) {
        return prettySafe(dsg.getDefaultGraph())
                && Iter.toList(dsg.listGraphNodes()).stream().allMatch(g -> prettySafe(dsg.getGraph(g)));
    }

    private static boolean blankInSequence(Node n, boolean inside) {
        if (SeqTerms.isSeq(n)) {
            for (Node e : SeqTerms.elements(n)) {
                if (blankInSequence(e, true)) {
                    return true;
                }
            }
            return false;
        }
        if (n.isTripleTerm()) {
            Triple t = n.getTriple();
            return blankInSequence(t.getSubject(), inside) || blankInSequence(t.getObject(), inside);
        }
        return inside && n.isBlank();
    }

    /** Jena's pretty Turtle and TriG, its private {@code TurtleWriter$} and {@code TriGWriter$}, with {@link SeqFormatter}. */
    private static final class Pretty extends TurtleShell {

        Pretty(IndentedWriter out, PrefixMap prefixes, String base, Context context) {
            super(out, prefixes, base, new SeqFormatter(createNodeFormatter(prefixes, base, context)), context);
        }

        void write(Graph graph) {
            writeBase(baseURI);
            writePrefixes(prefixMap);
            if ((baseURI != null || !prefixMap.isEmpty()) && !graph.isEmpty()) {
                out.println();
            }
            writeGraphTTL(graph);
        }

        void write(DatasetGraph dsg) {
            writeBase(baseURI);
            writePrefixes(prefixMap);
            if (!prefixMap.isEmpty() && !dsg.isEmpty()) {
                out.println();
            }
            Set<Node> names = Iter.toSet(dsg.listGraphNodes());
            boolean any = write(dsg, null, names);
            for (Node name : names) {
                if (any) {
                    out.println();
                }
                any |= write(dsg, name, names);
            }
        }

        private boolean write(DatasetGraph dsg, Node name, Set<Node> names) {
            boolean dft = name == Quad.tripleInQuad || Quad.isDefaultGraph(name);
            if (dft && dsg.getDefaultGraph().isEmpty()) {
                return false;
            }
            if (dft && !WriterConst.GDFT_BRACE) {
                writeGraphTTL(dsg, name, names);
                return true;
            }
            if (!dft) {
                writeNode(name);
                out.print(" ");
            }
            out.print("{");
            if (dft ? WriterConst.NL_GDFT_START : WriterConst.NL_GNMD_START) {
                out.println();
            } else {
                out.print(" ");
            }
            int indent = dft ? WriterConst.INDENT_GDFT : WriterConst.INDENT_GNMD;
            out.incIndent(indent);
            writeGraphTTL(dsg, name, names);
            out.decIndent(indent);
            if (dft ? WriterConst.NL_GDFT_END : WriterConst.NL_GNMD_END) {
                out.ensureStartOfLine();
            }
            out.println("}");
            return true;
        }
    }
}
