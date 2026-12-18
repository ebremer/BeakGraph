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
 * Changed for BeakGraph (STOCKJENA.md §2.5): adapted from Apache Jena 6.3.0 (BindingComparator, AggMinBase,
 * AggMaxBase), with the order of sequences of Jena's rdf-array branch (NodeCmp).
 */

package com.ebremer.beakgraph.rdfarray;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.TreeSet;
import org.apache.jena.graph.Node;
import org.apache.jena.query.Query;
import org.apache.jena.query.SortCondition;
import org.apache.jena.sparql.algebra.op.OpGroup;
import org.apache.jena.sparql.core.Var;
import org.apache.jena.sparql.engine.ExecutionContext;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.expr.Expr;
import org.apache.jena.sparql.expr.ExprAggregator;
import org.apache.jena.sparql.expr.ExprEvalException;
import org.apache.jena.sparql.expr.ExprList;
import org.apache.jena.sparql.expr.NodeValue;
import org.apache.jena.sparql.expr.aggregate.Accumulator;
import org.apache.jena.sparql.expr.aggregate.AccumulatorExpr;
import org.apache.jena.sparql.expr.aggregate.AggMax;
import org.apache.jena.sparql.expr.aggregate.AggMaxDistinct;
import org.apache.jena.sparql.expr.aggregate.AggMin;
import org.apache.jena.sparql.expr.aggregate.AggMinDistinct;
import org.apache.jena.sparql.expr.aggregate.Aggregator;
import org.apache.jena.sparql.expr.aggregate.AggregatorBase;
import org.apache.jena.sparql.function.FunctionEnv;
import org.apache.jena.sparql.util.NodeCmp;

/**
 * {@code ORDER BY}, {@code MIN} and {@code MAX} where sequences occur (STOCKJENA.md §2.5). Stock Jena's order
 * of terms has no place for one, and the whole query fails. Here, as on the Jena fork: after every other term,
 * element by element, an empty slot before every term, a proper prefix first. Any two other terms compare as
 * stock Jena compares them. Elements compare by their syntax, as terms do where Jena has no values to go by:
 * {@code ( 1 10 )} comes before {@code ( 1 2 )}.
 *
 * <p>{@code <}, {@code <=}, {@code >} and {@code >=} between sequences stay the error they are in stock Jena;
 * they are one on the fork too.
 */
public final class SeqOrder {

    private SeqOrder() {}

    private static boolean ours(Node n) {
        return SeqTerms.isSeq(n) || SeqTerms.isUndef(n);
    }

    /** Terms in order, null (unbound) first. */
    static int compareTerms(Node a, Node b) {
        if (!ours(a) && !ours(b)) {
            return NodeCmp.compareRDFTerms(a, b);
        }
        if (a == null || b == null) {
            return a == b ? 0 : a == null ? -1 : 1;
        }
        if (SeqTerms.isUndef(a) || SeqTerms.isUndef(b)) {
            return a == b ? 0 : SeqTerms.isUndef(a) ? -1 : 1;
        }
        if (!SeqTerms.isSeq(a) || !SeqTerms.isSeq(b)) {
            return SeqTerms.isSeq(a) ? 1 : -1;
        }
        List<Node> x = SeqTerms.elements(a);
        List<Node> y = SeqTerms.elements(b);
        for (int i = 0, n = Math.min(x.size(), y.size()); i < n; i++) {
            int c = compareTerms(x.get(i), y.get(i));
            if (c != 0) {
                return c;
            }
        }
        return Integer.compare(x.size(), y.size());
    }

    /** {@link NodeValue#compareAlways(NodeValue, NodeValue)}, with sequences. */
    public static int compareAlways(NodeValue a, NodeValue b) {
        Node x = a.asNode();
        Node y = b.asNode();
        return ours(x) || ours(y) ? compareTerms(x, y) : NodeValue.compareAlways(a, b);
    }

    /** Rows by {@code conditions}, as {@code BindingComparator} orders them. */
    public static Comparator<Binding> comparator(List<SortCondition> conditions, ExecutionContext execCxt) {
        return (r1, r2) -> {
            for (SortCondition sc : conditions) {
                NodeValue v1 = value(sc.getExpression(), r1, execCxt);
                NodeValue v2 = value(sc.getExpression(), r2, execCxt);
                int c = v1 == null || v2 == null ? Boolean.compare(v1 != null, v2 != null) : compareAlways(v1, v2);
                if (c != 0) {
                    return sc.getDirection() == Query.ORDER_DESCENDING ? -c : c;
                }
            }
            // Equal so far: by every variable, so that the order is the same each time.
            TreeSet<String> names = new TreeSet<>();
            r1.vars().forEachRemaining(v -> names.add(v.getName()));
            r2.vars().forEachRemaining(v -> names.add(v.getName()));
            for (String name : names) {
                int c = compareTerms(r1.get(Var.alloc(name)), r2.get(Var.alloc(name)));
                if (c != 0) {
                    return c;
                }
            }
            return 0;
        };
    }

    /** The value of {@code e} in a row; null for an error or an unbound variable. */
    private static NodeValue value(Expr e, Binding row, FunctionEnv env) {
        try {
            return SeqFunctions.value(e, row, env);
        } catch (ExprEvalException ex) {
            return null;
        }
    }

    /** {@code group} with a MIN and a MAX that order sequences, or itself when it has neither. */
    public static OpGroup withSequences(OpGroup group) {
        List<ExprAggregator> out = new ArrayList<>();
        boolean changed = false;
        for (ExprAggregator a : group.getAggregators()) {
            Aggregator agg = withSequences(a.getAggregator());
            changed |= agg != a.getAggregator();
            out.add(agg == a.getAggregator() ? a : new ExprAggregator(a.getVar(), agg));
        }
        return changed ? new OpGroup(group.getSubOp(), group.getGroupVars(), out) : group;
    }

    /** The MIN or MAX that {@code agg} is, ordering sequences; any other aggregate as it is. */
    public static Aggregator withSequences(Aggregator agg) {
        boolean max = agg instanceof AggMax || agg instanceof AggMaxDistinct;
        return max || agg instanceof AggMin || agg instanceof AggMinDistinct ? new Extreme(max, agg.getExprList().get(0)) : agg;
    }

    /** MIN or MAX; DISTINCT makes no difference to either. */
    private static final class Extreme extends AggregatorBase {
        private final boolean max;

        Extreme(boolean max, Expr expr) {
            super(max ? "MAX" : "MIN", false, expr);
            this.max = max;
        }

        @Override
        public Aggregator copy(ExprList exprs) {
            return new Extreme(max, exprs.get(0));
        }

        @Override
        public Node getValueEmpty() {
            return null;
        }

        @Override
        public Accumulator createAccumulator() {
            return new AccumulatorExpr(getExpr(), false) {
                private NodeValue best;

                @Override
                protected void accumulate(NodeValue nv, Binding binding, FunctionEnv env) {
                    if (best == null || (max ? compareAlways(best, nv) < 0 : compareAlways(best, nv) > 0)) {
                        best = nv;
                    }
                }

                @Override
                protected void accumulateError(Binding binding, FunctionEnv env) {}

                @Override
                protected NodeValue getAccValue() {
                    return best;
                }
            };
        }

        @Override
        public int hashCode() {
            return (max ? HC_AggMax : HC_AggMin) ^ getExpr().hashCode();
        }

        @Override
        public boolean equals(Aggregator other, boolean bySyntax) {
            return other instanceof Extreme e && e.max == max && exprList.equals(e.exprList, bySyntax);
        }
    }
}
