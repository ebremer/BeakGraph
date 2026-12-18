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
 * Changed for BeakGraph (STOCKJENA.md §2.4): the matching and UNNEST are adapted from the rdf-array branch
 * of Apache Jena (SolverRX3, QueryIterUnnest), on BeakGraph's terms.
 */

package com.ebremer.beakgraph.rdfarray;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import org.apache.jena.atlas.iterator.Iter;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.graph.Triple;
import org.apache.jena.query.QueryBuildException;
import org.apache.jena.sparql.core.BasicPattern;
import org.apache.jena.sparql.core.Var;
import org.apache.jena.sparql.engine.ExecutionContext;
import org.apache.jena.sparql.engine.QueryIterator;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.engine.binding.BindingBuilder;
import org.apache.jena.sparql.engine.binding.BindingFactory;
import org.apache.jena.sparql.engine.iterator.QueryIterAbortable;
import org.apache.jena.sparql.engine.iterator.QueryIterNullIterator;
import org.apache.jena.sparql.engine.iterator.QueryIterPlainWrapper;
import org.apache.jena.sparql.engine.iterator.QueryIterRepeatApply;
import org.apache.jena.sparql.pfunction.PropFuncArg;
import org.apache.jena.sparql.pfunction.PropertyFunction;
import org.apache.jena.sparql.pfunction.PropertyFunctionRegistry;
import org.apache.jena.sparql.util.NodeFactoryExtra;

/**
 * Sequence patterns on terms: what {@link SeqVocab#MATCH}'s arguments spell, the matching of a term with it,
 * and the two property functions. On a BeakGraph store the pattern goes back into the graph pattern it came
 * from and is matched on ids ({@link SeqAlgebra}); this answers everywhere else, and is the reference the
 * id-level matcher is checked against.
 */
public final class SequencePatterns {

    /** Names for a variable whose value evaluation put in its place; hidden, as a blank node's is. */
    private static final AtomicLong HIDDEN = new AtomicLong();

    private SequencePatterns() {}

    static void register(PropertyFunctionRegistry registry) {
        registry.put(SeqVocab.MATCH, uri -> new Match());
        registry.put(SeqVocab.MEMBERS, uri -> new Members());
    }

    static void remove(PropertyFunctionRegistry registry) {
        registry.remove(SeqVocab.MATCH);
        registry.remove(SeqVocab.MEMBERS);
    }

    // ---------------------------------------------------------------- the pattern

    /**
     * A pattern read from its arguments: a sequence that may hold variables and gaps, and the variables whose
     * values evaluation had put in their place, each under a hidden name (null when there is none).
     */
    record Read(Node pattern, Binding bound) {}

    static Read read(PropFuncArg args) {
        List<Node> words = args.getArgList();
        if (words == null || words.isEmpty() || !SeqFunctions.isWord(words.get(0), SeqVocab.SEQUENCE)) {
            throw new QueryBuildException("<" + SeqVocab.MATCH + "> is written by BeakGraph for a sequence pattern: " + args);
        }
        Reader r = new Reader(words);
        Node pattern = r.elements(false);
        return new Read(pattern, r.hidden ? r.bound.build() : null);
    }

    private static final class Reader {
        final List<Node> words;
        final BindingBuilder bound = BindingFactory.builder();
        boolean hidden;
        int i = 1;

        Reader(List<Node> words) {
            this.words = words;
        }

        Node next() {
            if (i >= words.size()) {
                throw new QueryBuildException("a sequence pattern's arguments end early");
            }
            return words.get(i++);
        }

        Node elements(boolean nested) {
            List<Node> out = new ArrayList<>();
            for (;;) {
                if (!nested && i == words.size()) {
                    return SeqTerms.create(out);
                }
                Node word = next();
                if (nested && SeqFunctions.isWord(word, SeqVocab.CLOSE)) {
                    return SeqTerms.create(out);
                }
                out.add(element(word));
            }
        }

        Node element(Node word) {
            switch (word.isURI() ? word.getURI() : "") {
                case SeqVocab.GAP:
                    return SeqTerms.gap();
                case SeqVocab.RUN:
                    return SeqTerms.gap(variable(next()));
                case SeqVocab.UNDEF:
                    return SeqTerms.UNDEF;
                case SeqVocab.OPEN:
                    return elements(true);
                case SeqVocab.VALUE:
                    return next();
                case SeqVocab.VARIABLE:
                    return variable(next());
                case SeqVocab.TRIPLE:
                    Node s = element(next());
                    Node p = element(next());
                    return NodeFactory.createTripleTerm(s, p, element(next()));
                default:
                    throw new QueryBuildException("a sequence pattern's arguments hold " + word);
            }
        }

        Var variable(Node n) {
            if (Var.isVar(n)) {
                return Var.alloc(n);
            }
            Var v = Var.alloc("?bgs" + HIDDEN.incrementAndGet());
            bound.add(v, n);
            hidden = true;
            return v;
        }
    }

    // ---------------------------------------------------------------- matching

    /** The bindings, none or more, that extend {@code input} so that {@code pattern} is {@code data}. */
    static Iterator<Binding> match(Binding input, Node data, Node pattern) {
        // An empty slot has no value to bind: a variable leaves the binding as it is, as UNDEF does in
        // VALUES. Of the constants, only undef itself matches it.
        if (SeqTerms.isUndef(data)) {
            return pattern.isVariable() || SeqTerms.isUndef(pattern) ? Iter.singletonIterator(input) : Iter.nullIterator();
        }
        if (pattern.isVariable()) {
            Var v = Var.alloc(pattern);
            Node value = input.get(v);
            if (value == null) {
                return Iter.singletonIterator(BindingFactory.binding(input, v, data));
            }
            pattern = value;
        }
        if (pattern.isConcrete()) {
            return data.sameTermAs(pattern) ? Iter.singletonIterator(input) : Iter.nullIterator();
        }
        if (pattern.isTripleTerm()) {
            return data.isTripleTerm() ? match(input, data.getTriple(), pattern.getTriple()) : Iter.nullIterator();
        }
        if (SeqTerms.isSeq(pattern) && SeqTerms.isSeq(data)) {
            return members(input, SeqTerms.elements(pattern), 0, SeqTerms.elements(data), 0);
        }
        return Iter.nullIterator();
    }

    private static Iterator<Binding> match(Binding input, Triple data, Triple pattern) {
        Iterator<Binding> it = match(input, data.getSubject(), pattern.getSubject());
        it = Iter.flatMap(it, b -> match(b, data.getPredicate(), pattern.getPredicate()));
        return Iter.flatMap(it, b -> match(b, data.getObject(), pattern.getObject()));
    }

    /**
     * The pattern's elements from {@code i} with the data's from {@code j}. A gap takes any run of elements,
     * every length tried; a named gap also matches its variable with that run, as a sequence.
     */
    private static Iterator<Binding> members(Binding input, List<Node> pattern, int i, List<Node> data, int j) {
        Binding b = input;
        while (i < pattern.size()) {
            Node p = pattern.get(i);
            if (SeqTerms.isGap(p)) {
                break;
            }
            if (j >= data.size()) {
                return Iter.nullIterator();
            }
            if (!p.isVariable() && !p.isConcrete()) {       // nested: it may match in more than one way
                int ni = i + 1;
                int nj = j + 1;
                return Iter.flatMap(match(b, data.get(j), p), x -> members(x, pattern, ni, data, nj));
            }
            Iterator<Binding> one = match(b, data.get(j), p);
            if (!one.hasNext()) {
                return Iter.nullIterator();
            }
            b = one.next();
            i++;
            j++;
        }
        if (i == pattern.size()) {
            return j == data.size() ? Iter.singletonIterator(b) : Iter.nullIterator();
        }
        Var run = SeqTerms.gapVar(pattern.get(i));
        Binding from = b;
        int start = j;
        int after = i + 1;
        if (run == null && after == pattern.size()) {
            return Iter.singletonIterator(from);        // the last gap takes what is left
        }
        return Iter.flatMap(IntStream.rangeClosed(j, data.size()).iterator(), k -> {
            if (run == null) {
                return members(from, pattern, after, data, k);
            }
            return Iter.flatMap(match(from, SeqTerms.create(data.subList(start, k)), run),
                    x -> members(x, pattern, after, data, k));
        });
    }

    /**
     * {@code bgp}, some of whose triples hold sequence patterns, over {@code graph} by its {@code find}, in
     * the order written: what the fork's SolverRX3 did. Matches on the pattern as written, not with bound
     * values put in it, for a bound variable still meets an empty slot.
     */
    public static QueryIterator solve(Graph graph, BasicPattern bgp, QueryIterator input, ExecutionContext execCxt) {
        Iterator<Binding> chain = input;
        for (Triple t : bgp) {
            chain = Iter.flatMap(chain, b -> {
                Iterator<Triple> found = graph.find(constant(b, t.getSubject()), constant(b, t.getPredicate()),
                        constant(b, t.getObject()));
                return Iter.flatMap(found, d -> match(b, d, t));
            });
        }
        return new QueryIterAbortable(chain, new ArrayList<>(), input, execCxt);
    }

    private static Node constant(Binding b, Node n) {
        if (n.isVariable()) {
            Node value = b.get(Var.alloc(n));
            return value == null ? Node.ANY : value;
        }
        return n.isConcrete() ? n : Node.ANY;
    }

    private static Node value(Binding b, PropFuncArg arg) {
        Node n = arg.getArg();
        return Var.isVar(n) ? b.get(Var.alloc(n)) : n;
    }

    /** {@code binding} and the hidden variables of a pattern. */
    static Binding with(Binding binding, Binding bound) {
        return bound == null ? binding : BindingFactory.builder(binding).addAll(bound).build();
    }

    // ---------------------------------------------------------------- the property functions

    private static final class Match implements PropertyFunction {
        @Override
        public void build(PropFuncArg subject, Node predicate, PropFuncArg object, ExecutionContext execCxt) {}

        @Override
        public QueryIterator exec(QueryIterator input, PropFuncArg subject, Node predicate, PropFuncArg object,
                                  ExecutionContext execCxt) {
            Read read = read(object);
            return new QueryIterRepeatApply(input, execCxt) {
                @Override
                protected QueryIterator nextStage(Binding binding) {
                    Node seq = value(binding, subject);
                    if (!SeqTerms.isSeq(seq)) {
                        return QueryIterNullIterator.create(getExecContext());
                    }
                    Binding from = with(binding, read.bound());
                    return QueryIterPlainWrapper.create(match(from, seq, read.pattern()), getExecContext());
                }
            };
        }
    }

    /** UNNEST: a row for each member; at an empty slot the member stays unbound. Nothing for what is not a sequence. */
    private static final class Members implements PropertyFunction {
        @Override
        public void build(PropFuncArg subject, Node predicate, PropFuncArg object, ExecutionContext execCxt) {
            if (object.getArgListSize() < 1 || object.getArgListSize() > 2) {
                throw new QueryBuildException("<" + SeqVocab.MEMBERS + "> takes ( ?member ) or ( ?member ?position )");
            }
        }

        @Override
        public QueryIterator exec(QueryIterator input, PropFuncArg subject, Node predicate, PropFuncArg object,
                                  ExecutionContext execCxt) {
            Node member = object.getArg(0);
            Node position = object.getArgListSize() == 2 ? object.getArg(1) : null;
            return new QueryIterRepeatApply(input, execCxt) {
                @Override
                protected QueryIterator nextStage(Binding binding) {
                    Node seq = value(binding, subject);
                    if (!SeqTerms.isSeq(seq)) {
                        return QueryIterNullIterator.create(getExecContext());
                    }
                    List<Node> elements = SeqTerms.elements(seq);
                    List<Binding> rows = new ArrayList<>(elements.size());
                    for (int i = 0; i < elements.size(); i++) {
                        BindingBuilder b = BindingFactory.builder(binding);
                        Node e = elements.get(i);
                        if ((SeqTerms.isUndef(e) || set(b, member, e))
                                && (position == null || set(b, position, NodeFactoryExtra.intToNode(i + 1)))) {
                            rows.add(b.build());
                        }
                    }
                    return QueryIterPlainWrapper.create(rows.iterator(), getExecContext());
                }
            };
        }

        /** Binds {@code arg} to {@code value}, or, when it has a value already, whether they are the same. */
        private static boolean set(BindingBuilder b, Node arg, Node value) {
            if (!Var.isVar(arg)) {
                return arg.sameValueAs(value);
            }
            Var v = Var.alloc(arg);
            if (b.contains(v)) {
                return b.get(v).sameValueAs(value);
            }
            b.add(v, value);
            return true;
        }
    }
}
