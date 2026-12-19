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
 * Changed for BeakGraph (STOCKJENA.md §2.7): the description is adapted from Apache Jena 6.3.0's
 * org.apache.jena.sparql.core.describe.DescribeBNodeClosure, org.apache.jena.sparql.util.Closure and
 * org.apache.jena.sparql.exec.QueryExecDataset.describe, over graphs instead of models; isTerm is
 * NodeUtils.isValidAsRDF as Jena's rdf-array branch has it.
 */

package com.ebremer.beakgraph.rdfarray;

import com.ebremer.beakgraph.core.lib.InitBeakGraph;
import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import org.apache.jena.atlas.iterator.Iter;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.graph.Triple;
import org.apache.jena.query.Dataset;
import org.apache.jena.query.Query;
import org.apache.jena.query.QueryExecution;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.sparql.ARQConstants;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.Quad;
import org.apache.jena.sparql.core.Var;
import org.apache.jena.sparql.core.describe.DescribeBNodeClosureFactory;
import org.apache.jena.sparql.core.describe.DescribeHandler;
import org.apache.jena.sparql.core.describe.DescribeHandlerFactory;
import org.apache.jena.sparql.core.describe.DescribeHandlerRegistry;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.exec.QueryExec;
import org.apache.jena.sparql.exec.RowSet;
import org.apache.jena.sparql.graph.GraphFactory;
import org.apache.jena.sparql.syntax.ElementGroup;
import org.apache.jena.sparql.util.Context;

/**
 * The answers of CONSTRUCT and DESCRIBE over data with RDF-array sequences (STOCKJENA.md §2.7). Jena's
 * {@code execConstruct} drops a triple whose object is a sequence, without a word, and its DESCRIBE reads the
 * data through the Model API, which throws for one. Both are answered here as Jena answers them otherwise, with
 * rdf-array on or off.
 */
public final class GraphAnswers {

    // Jena's start-up calls apply(), and making a Jena object starts Jena: this class's own fields must not.
    private static final DescribeHandlerFactory HANDLER = Handler::new;

    /** What is made of Jena's objects, once something is asked. */
    private static final class Made {
        static final Var S = Var.alloc("s");
        static final Var G = Var.alloc("g");
        static final Query GRAPHS = QueryFactory.create("SELECT DISTINCT ?g { GRAPH ?g { ?s ?p ?o } }");
        static final Node ANY_OBJECT = NodeFactory.createURI("urn:x-beakgraph:object");
    }

    private GraphAnswers() {}

    // ---- CONSTRUCT

    /**
     * The triples of a CONSTRUCT, one solution after another: {@link QueryExecution#execConstructTriples()}, with
     * the triples whose object is a sequence. They are Jena's own: it fills a template of quads without asking
     * what a term is, and the question is asked here.
     */
    public static Iterator<Triple> construct(QueryExecution qe) {
        Iterator<Quad> quads = qe.execConstructQuads();
        return Iter.iter(quads).filter(q -> q.getGraph().equals(Quad.defaultGraphNodeGenerated)
                && isTriple(q.getSubject(), q.getPredicate(), q.getObject())).map(Quad::asTriple);
    }

    private static boolean isTriple(Node s, Node p, Node o) {
        return org.apache.jena.sparql.util.NodeUtils.isValidAsRDF(s, p, Made.ANY_OBJECT) && isTerm(o);
    }

    /** Whether {@code n} may be the object of a triple, or an element of a sequence that is not a slot. */
    private static boolean isTerm(Node n) {
        if (SeqTerms.isSeq(n)) {
            for (Node e : SeqTerms.elements(n)) {
                if (!SeqTerms.isUndef(e) && !isTerm(e)) {
                    return false;
                }
            }
            return true;
        }
        if (n.isTripleTerm()) {
            Triple t = n.getTriple();
            return isTriple(t.getSubject(), t.getPredicate(), t.getObject());
        }
        return n.isURI() || n.isBlank() || n.isLiteral();
    }

    // ---- DESCRIBE

    /** The SELECT that finds what {@code describe} describes: what to execute, and give to {@link #describe}. */
    public static Query selectOf(Query describe) {
        Query select = describe.cloneQuery();
        select.setQuerySelectType();
        if (select.getQueryPattern() == null) {
            select.setQueryPattern(new ElementGroup());
        }
        return select;
    }

    /**
     * The answer of {@code describe} over {@code data}: the blank node closure of each node that the rows of
     * {@code rows}, an execution of its {@link #selectOf}, hold and of each it names, in the default graph and in
     * each named graph - one named by a blank node too, on which Jena's handler fails (TODO.md, BG-456).
     */
    public static Graph describe(Dataset data, Query describe, QueryExecution rows) {
        Set<Node> nodes = new HashSet<>();
        RowSet rs = RowSet.adapt(rows.execSelect());
        List<Var> vars = rs.getResultVars();
        while (rs.hasNext()) {
            Binding b = rs.next();
            for (Var v : vars) {
                Node n = b.get(v);
                if (n != null) {
                    nodes.add(n);
                }
            }
        }
        if (describe.getResultURIs() != null) {
            nodes.addAll(describe.getResultURIs());
        }
        Graph answer = GraphFactory.createDefaultGraph();
        for (Node n : nodes) {
            if (n.isURI() || n.isBlank()) {
                describe(data.asDatasetGraph(), n, answer);
            }
        }
        return answer;
    }

    /** Adds to {@code answer} the closure of {@code n} in each graph of {@code data}. */
    private static void describe(DatasetGraph data, Node n, Graph answer) {
        closure(data.getDefaultGraph(), n, answer, new HashSet<>());
        // A query, not a walk of all graphs: few of many may hold the node.
        try (QueryExec qe = QueryExec.dataset(data).query(Made.GRAPHS).substitution(Made.S, n).build()) {
            qe.select().forEachRemaining(b -> closure(data.getGraph(b.get(Made.G)), n, answer, new HashSet<>()));
        }
    }

    /** The triples {@code n} is the subject of, and those of each blank node they lead to. */
    private static void closure(Graph g, Node n, Graph answer, Collection<Node> visited) {
        visited.add(n);
        Iterator<Triple> it = g.find(n, Node.ANY, Node.ANY);
        try {
            while (it.hasNext()) {
                Triple t = it.next();
                answer.add(t);
                Node o = t.getObject();
                if (o.isBlank() && !visited.contains(o)) {
                    closure(g, o, answer, visited);
                }
            }
        } finally {
            Iter.close(it);
        }
    }

    /** Jena's handler over graphs, for a program that calls {@code execDescribe} itself. */
    private static final class Handler implements DescribeHandler {
        private Graph answer;
        private DatasetGraph data;

        @Override
        public void start(Model model, Context context) {
            answer = model.getGraph();
            Object d = context.get(ARQConstants.sysCurrentDataset);
            data = d instanceof Dataset ds ? ds.asDatasetGraph() : (DatasetGraph) d;
        }

        @Override
        public void describe(Resource r) {
            GraphAnswers.describe(data, r.asNode(), answer);
        }

        @Override
        public void finish() {}
    }

    /** The handler of Jena's that {@link #HANDLER} replaced. */
    private static DescribeHandlerFactory jenas;

    /** Puts {@link Handler} in the place of Jena's handler ({@code on}), or Jena's back. Another program's stays. */
    static void apply(boolean on) {
        InitBeakGraph.ensureStarted(); // before the lock, which its start-up takes; and Jena's registry cannot be its first class
        applyStarted(on);
    }

    private static synchronized void applyStarted(boolean on) {
        DescribeHandlerRegistry registry = DescribeHandlerRegistry.get();
        List<DescribeHandlerFactory> handlers = Iter.toList(registry.handlers());
        List<DescribeHandlerFactory> now = new ArrayList<>(handlers);
        for (int i = 0; i < now.size(); i++) {
            DescribeHandlerFactory f = now.get(i);
            if (on && f instanceof DescribeBNodeClosureFactory) {
                jenas = f;
                now.set(i, HANDLER);
            } else if (!on && f == HANDLER) {
                now.set(i, jenas);
            }
        }
        if (!now.equals(handlers)) {
            registry.clear();
            now.reversed().forEach(registry::add); // it adds at the front
        }
    }

    /** Whether {@link Handler} is registered. */
    static boolean registered() {
        InitBeakGraph.ensureStarted();
        return Iter.toList(DescribeHandlerRegistry.get().handlers()).contains(HANDLER);
    }
}
