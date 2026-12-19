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
 * Changed for BeakGraph (STOCKJENA.md §2.3): adapted from the rdf-array branch of Apache Jena
 * (SeqFunctions, E_MkSeq), as functions a query calls by IRI.
 */

package com.ebremer.beakgraph.rdfarray;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.util.ArrayList;
import java.util.List;
import org.apache.jena.graph.Node;
import org.apache.jena.query.QueryBuildException;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.expr.Expr;
import org.apache.jena.sparql.expr.ExprEvalException;
import org.apache.jena.sparql.expr.ExprList;
import org.apache.jena.sparql.expr.NodeValue;
import org.apache.jena.sparql.expr.nodevalue.NodeValueNode;
import org.apache.jena.sparql.function.Function;
import org.apache.jena.sparql.function.FunctionEnv;
import org.apache.jena.sparql.function.FunctionRegistry;
import org.apache.jena.sparql.util.Context;

/**
 * SPARQL-array's functions ({@link SeqVocab}): {@code SEQ}, {@code SEQLEN}, {@code isSEQ}, {@code s[i]},
 * slices, and {@code IN} and {@code NOT IN} of a sequence. They answer as the Jena fork's did.
 */
public final class SeqFunctions {

    @FunctionalInterface
    private interface Body {
        NodeValue eval(List<NodeValue> args);
    }

    private SeqFunctions() {}

    /** Puts the functions in {@code registry}. */
    public static void register(FunctionRegistry registry) {
        registry.put(SeqVocab.MAKE, uri -> new Make());
        put(registry, SeqVocab.LENGTH, 1, a -> NodeValue.makeInteger(elements("SEQLEN", a.get(0)).size()));
        put(registry, SeqVocab.IS, 1, a -> NodeValue.booleanReturn(SeqTerms.isSeq(a.get(0).asNode())));
        put(registry, SeqVocab.AT, 2, a -> at(a.get(0), a.get(1)));
        put(registry, SeqVocab.SLICE, 3, a -> slice(a.get(0), a.get(1), a.get(2)));
        put(registry, SeqVocab.IN, 2, a -> NodeValue.booleanReturn(in(a.get(0), a.get(1))));
        put(registry, SeqVocab.NOT_IN, 2, a -> NodeValue.booleanReturn(!in(a.get(0), a.get(1))));
    }

    /** Takes them out of {@code registry}. */
    public static void remove(FunctionRegistry registry) {
        for (String f : new String[] {SeqVocab.MAKE, SeqVocab.LENGTH, SeqVocab.IS, SeqVocab.AT, SeqVocab.SLICE,
                                      SeqVocab.IN, SeqVocab.NOT_IN}) {
            registry.remove(f);
        }
    }

    private static void put(FunctionRegistry registry, String uri, int args, Body body) {
        registry.put(uri, u -> new Simple(args, body));
    }

    private record Simple(int arity, Body body) implements Function {
        @Override
        public void build(String uri, ExprList args, Context context) {
            if (args.size() != arity) {
                throw new QueryBuildException("<" + uri + "> takes " + arity + " arguments, and has " + args.size());
            }
        }

        @Override
        public NodeValue exec(Binding binding, ExprList args, String uri, FunctionEnv env) {
            List<NodeValue> values = new ArrayList<>(args.size());
            for (Expr e : args) {
                values.add(value(e, binding, env));
            }
            return body.eval(values);
        }
    }

    /**
     * {@code e} in {@code binding}. A variable's sequence is wrapped as it is: {@code NodeValue.makeNode} keeps
     * values in a cache by the node's hash, and a sequence's hash reads every element, which a store decodes
     * as they are read.
     */
    static NodeValue value(Expr e, Binding binding, FunctionEnv env) {
        if (e.isVariable() && binding != null && SeqTerms.isSeq(binding.get(e.asVar()))) {
            return new NodeValueNode(binding.get(e.asVar()));
        }
        return e.eval(binding, env);
    }

    private static NodeValue value(Node n) {
        return SeqTerms.isSeq(n) ? new NodeValueNode(n) : NodeValue.makeNode(n);
    }

    /** {@code SEQ(...)}: {@code undef}, and a variable alone that is not bound, is an empty slot; any other error is one. */
    private static final class Make implements Function {
        @Override
        public void build(String uri, ExprList args, Context context) {}

        @Override
        public NodeValue exec(Binding binding, ExprList args, String uri, FunctionEnv env) {
            List<Node> elements = new ArrayList<>(args.size());
            for (Expr e : args) {
                if (e.isVariable() && !binding.contains(e.asVar())) {
                    elements.add(SeqTerms.UNDEF);
                    continue;
                }
                Node n = value(e, binding, env).asNode();
                elements.add(isWord(n, SeqVocab.UNDEF) ? SeqTerms.UNDEF : n);
            }
            return value(SeqTerms.create(elements));
        }
    }

    static boolean isWord(Node n, String word) {
        return n != null && n.isURI() && n.getURI().equals(word);
    }

    private static List<Node> elements(String function, NodeValue nv) {
        Node n = nv.asNode();
        if (!SeqTerms.isSeq(n)) {
            throw new ExprEvalException(function + ": not a sequence: " + nv);
        }
        return SeqTerms.elements(n);
    }

    /** {@code seq[index]}, from 1: an error outside the sequence and at an empty slot. */
    private static NodeValue at(NodeValue seq, NodeValue index) {
        List<Node> elements = elements("index", seq);
        int i = integer("index", index);
        if (i < 1 || i > elements.size()) {
            throw new ExprEvalException("index: out of range (1.." + elements.size() + "): " + index);
        }
        Node e = elements.get(i - 1);
        if (SeqTerms.isUndef(e)) {
            throw new ExprEvalException("index: empty slot: " + index);
        }
        return value(e);
    }

    /** {@code seq[from...to]}, both included, from 1, clamped to the sequence; {@link SeqVocab#END} is an end not written. */
    private static NodeValue slice(NodeValue seq, NodeValue nvFrom, NodeValue nvTo) {
        List<Node> elements = elements("slice", seq);
        int from = isWord(nvFrom.asNode(), SeqVocab.END) ? 1 : bound(nvFrom, 1);
        int to = isWord(nvTo.asNode(), SeqVocab.END) ? elements.size() : bound(nvTo, 0);
        int start = Math.min(from - 1, elements.size());
        int end = Math.min(to, elements.size());
        return value(SeqTerms.create(start >= end ? List.<Node>of() : elements.subList(start, end)));
    }

    private static int bound(NodeValue nv, int least) {
        int x = integer("slice", nv);
        if (x < least) {
            throw new ExprEvalException("slice: an end must be at least " + least + ": " + nv);
        }
        return x;
    }

    private static int integer(String function, NodeValue nv) {
        if (!nv.isInteger()) {
            throw new ExprEvalException(function + ": not an integer: " + nv);
        }
        try {
            return nv.getInteger().intValueExact();
        } catch (ArithmeticException ex) {
            throw new ExprEvalException(function + ": out of range: " + nv);
        }
    }

    /** Whether some member equals ({@code =}) the needle. An empty slot holds nothing; a member not comparable is not equal. */
    private static boolean in(NodeValue needle, NodeValue seq) {
        for (Node e : elements("IN", seq)) {
            if (SeqTerms.isUndef(e)) {
                continue;
            }
            try {
                if (NodeValue.sameValueAs(needle, value(e))) {
                    return true;
                }
            } catch (ExprEvalException notComparable) {
                // not equal
            }
        }
        return false;
    }
}
