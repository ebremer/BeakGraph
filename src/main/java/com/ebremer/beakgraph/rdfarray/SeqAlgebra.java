package com.ebremer.beakgraph.rdfarray;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.graph.Triple;
import org.apache.jena.query.ARQ;
import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.algebra.OpVisitorBase;
import org.apache.jena.sparql.algebra.TransformCopy;
import org.apache.jena.sparql.algebra.Transformer;
import org.apache.jena.sparql.algebra.op.OpAssign;
import org.apache.jena.sparql.algebra.op.OpBGP;
import org.apache.jena.sparql.algebra.op.OpExtend;
import org.apache.jena.sparql.algebra.op.OpFilter;
import org.apache.jena.sparql.algebra.op.OpGraph;
import org.apache.jena.sparql.algebra.op.OpGroup;
import org.apache.jena.sparql.algebra.op.OpLateral;
import org.apache.jena.sparql.algebra.op.OpLeftJoin;
import org.apache.jena.sparql.algebra.op.OpPath;
import org.apache.jena.sparql.algebra.op.OpPropFunc;
import org.apache.jena.sparql.algebra.op.OpSequence;
import org.apache.jena.sparql.algebra.op.OpTable;
import org.apache.jena.sparql.algebra.op.OpUnfold;
import org.apache.jena.sparql.algebra.optimize.TransformPropertyFunction;
import org.apache.jena.sparql.algebra.walker.Walker;
import org.apache.jena.sparql.core.BasicPattern;
import org.apache.jena.sparql.core.Var;
import org.apache.jena.sparql.core.VarExprList;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.expr.ExprList;
import org.apache.jena.sparql.expr.ExprVars;
import org.apache.jena.sparql.expr.ExprVisitorBase;
import org.apache.jena.sparql.pfunction.PropFuncArg;
import org.apache.jena.sparql.util.Context;
import org.apache.jena.sparql.util.VarUtils;
import org.apache.jena.vocabulary.RDF;

/**
 * A rewritten query's algebra over a BeakGraph store (STOCKJENA.md §2.4).
 *
 * <p>Jena plans a sequence pattern as a property function, so that it sees the pattern's variables; then
 * {@link #fold} puts the pattern back where it was written, as the object of its triple, and BeakGraph's engine
 * answers the whole graph pattern on ids: its order, its filters, its parallel scans and groupings as for any
 * other. {@link #prepare} comes before Jena's optimizer, which takes a property function's variables to be
 * always bound. One at an empty slot is not.
 */
public final class SeqAlgebra {

    private SeqAlgebra() {}

    private static boolean is(OpPropFunc op, String function) {
        return op.getProperty().isURI() && op.getProperty().getURI().equals(function);
    }

    /** Whether {@code op} has a sequence pattern or an UNNEST, in an EXISTS too. */
    private static boolean uses(Op op) {
        boolean[] found = {false};
        Walker.walk(op, new OpVisitorBase() {
            @Override
            public void visit(OpBGP bgp) {
                for (Triple t : bgp.getPattern()) {
                    found[0] |= t.getPredicate().isURI() && (t.getPredicate().getURI().equals(SeqVocab.MATCH)
                            || t.getPredicate().getURI().equals(SeqVocab.MEMBERS));
                }
            }

            @Override
            public void visit(OpPropFunc pf) {
                found[0] |= is(pf, SeqVocab.MATCH) || is(pf, SeqVocab.MEMBERS);
            }
        }, new ExprVisitorBase());
        return found[0];
    }

    /**
     * {@code op} made ready for Jena's optimizer, and {@code context}, this execution's own, set for it.
     *
     * @param slots whether a sequence pattern may leave a variable unbound: the store holds an empty slot
     */
    public static Op prepare(Op op, Context context, boolean slots) {
        if (!uses(op)) {
            return op;
        }
        op = Transformer.transform(new TransformPropertyFunction(context), op);
        op = Transformer.transform(new TransformCopy() {
            @Override
            public Op transform(OpLateral lateral, Op left, Op right) {
                // UNNEST is written LATERAL; its property function reads each row of its input by itself.
                if (right instanceof OpPropFunc pf && is(pf, SeqVocab.MEMBERS)
                        && pf.getSubOp() instanceof OpTable table && table.isJoinIdentity()) {
                    return new OpPropFunc(pf.getProperty(), pf.getSubjectArgs(), pf.getObjectArgs(), left);
                }
                return super.transform(lateral, left, right);
            }
        }, op);

        Uses uses = new Uses(slots);
        Walker.walk(op, uses, new ExprVisitorBase());
        if (uses.mayBeUnbound.stream().anyMatch(v -> uses.places.getOrDefault(v, 0) > 1)) {
            // Another part of the query may still bind the variable: a filter waits for all of them.
            context.set(ARQ.optFilterPlacement, false);
        }
        if (uses.mayBeUnbound.stream().anyMatch(uses.filtered::contains)) {
            // ?x = value must not become a value in ?x's place, which an unbound ?x would pass.
            context.set(ARQ.optFilterEquality, false);
            context.set(ARQ.optFilterImplicitJoin, false);
            context.set(ARQ.optFilterDisjunction, false);
        }
        return op;
    }

    /** The variables an empty slot may leave unbound, how many parts of the query bind each, and those filters read. */
    private static final class Uses extends OpVisitorBase {
        final boolean slots;
        final Set<Var> mayBeUnbound = new HashSet<>();
        final Map<Var, Integer> places = new HashMap<>();
        final Set<Var> filtered = new HashSet<>();

        Uses(boolean slots) {
            this.slots = slots;
        }

        private void place(Set<Var> vars) {
            vars.forEach(v -> places.merge(v, 1, Integer::sum));
        }

        private void read(ExprList exprs) {
            if (exprs != null) {
                ExprVars.varsMentioned(filtered, exprs);
            }
        }

        @Override
        public void visit(OpPropFunc pf) {
            Set<Var> vars = new HashSet<>();
            PropFuncArg.addVars(vars, pf.getObjectArgs());
            if (is(pf, SeqVocab.MATCH)) {
                if (slots) {
                    mayBeUnbound.addAll(vars);
                }
            } else if (is(pf, SeqVocab.MEMBERS) && Var.isVar(pf.getObjectArgs().getArg(0))) {
                mayBeUnbound.add(Var.alloc(pf.getObjectArgs().getArg(0)));
            }
            PropFuncArg.addVars(vars, pf.getSubjectArgs());
            place(vars);
        }

        @Override
        public void visit(OpBGP bgp) {
            for (Triple t : bgp.getPattern()) {
                Set<Var> vars = new HashSet<>();
                VarUtils.addVarsFromTriple(vars, t);
                place(vars);
            }
        }

        @Override
        public void visit(OpPath path) {
            Set<Var> vars = new HashSet<>();
            VarUtils.addVarsFromTriplePath(vars, path.getTriplePath());
            place(vars);
        }

        @Override
        public void visit(OpTable table) {
            place(new HashSet<>(table.getTable().getVars()));
        }

        @Override
        public void visit(OpExtend extend) {
            place(new HashSet<>(extend.getVarExprList().getVars()));
        }

        @Override
        public void visit(OpAssign assign) {
            place(new HashSet<>(assign.getVarExprList().getVars()));
        }

        @Override
        public void visit(OpUnfold unfold) {
            place(Set.of(unfold.getVar1()));
            if (unfold.getVar2() != null) {
                place(Set.of(unfold.getVar2()));
            }
        }

        @Override
        public void visit(OpGroup group) {
            place(new HashSet<>(group.getGroupVars().getVars()));
        }

        @Override
        public void visit(OpGraph graph) {
            if (Var.isVar(graph.getNode())) {
                place(Set.of(Var.alloc(graph.getNode())));
            }
        }

        @Override
        public void visit(OpFilter filter) {
            read(filter.getExprs());
        }

        @Override
        public void visit(OpLeftJoin join) {
            read(join.getExprs());
        }
    }

    // ---------------------------------------------------------------- folding

    /**
     * {@code op} with the variables of its folded patterns where Jena looks for variables: for {@code OpVars},
     * not to be run. Jena sees those of a triple term, and not those of a sequence, so each pattern is
     * written as triple terms of its elements.
     */
    public static Op exposed(Op op) {
        return Transformer.transform(new TransformCopy() {
            @Override
            public Op transform(OpBGP bgp) {
                if (!SeqTerms.holdsPattern(bgp.getPattern())) {
                    return bgp;
                }
                BasicPattern out = new BasicPattern();
                for (Triple t : bgp.getPattern()) {
                    out.add(Triple.create(expose(t.getSubject()), t.getPredicate(), expose(t.getObject())));
                }
                return new OpBGP(out);
            }
        }, op);
    }

    private static Node expose(Node n) {
        if (SeqTerms.isGap(n)) {
            return SeqTerms.gapVar(n) == null ? RDF.Nodes.nil : SeqTerms.gapVar(n);
        }
        if (!SeqTerms.isSeq(n)) {
            return n;
        }
        Node out = RDF.Nodes.nil;
        for (Node e : SeqTerms.elements(n)) {
            if (!e.isConcrete()) {
                out = NodeFactory.createTripleTerm(expose(e), RDF.Nodes.rest, out);
            }
        }
        return out;
    }

    /**
     * {@code op} with each sequence pattern back in the triple it was written in, where it can go. What cannot
     * - a sequence a path or a BIND gives, one that is a subject - stays a property function.
     */
    public static Op fold(Op op, boolean slots) {
        return Transformer.transform(new Fold(slots, null), op);
    }

    /** One property function folded as it runs: {@link #op()}, its input rows first given {@link #bound()}. */
    public record Folded(Op op, Binding bound) {}

    /**
     * {@code pf} folded when it is about to run, or null when it cannot be. By then evaluation (LATERAL, EXISTS)
     * may have put values in variables' places, which the input rows must carry instead ({@link SequencePatterns#read}).
     */
    public static Folded foldNow(OpPropFunc pf) {
        if (!is(pf, SeqVocab.MATCH)) {
            return null;
        }
        List<Binding> bound = new ArrayList<>();
        Op op = Transformer.transform(new Fold(true, bound), pf);
        if (op instanceof OpPropFunc) {
            return null;
        }
        Binding all = null;
        for (Binding b : bound) {
            all = all == null ? b : SequencePatterns.with(all, b);
        }
        return new Folded(op, all);
    }

    private static final class Fold extends TransformCopy {
        private final boolean slots;
        private final List<Binding> bound;      // null when planning: no input to add to

        Fold(boolean slots, List<Binding> bound) {
            this.slots = slots;
            this.bound = bound;
        }

        @Override
        public Op transform(OpPropFunc pf, Op sub) {
            if (is(pf, SeqVocab.MEMBERS) && Var.isVar(pf.getSubjectArgs().getArg())) {
                // UNNEST(?seq AS ...) was written with BIND(?seq AS ?u), which says where ?seq may come from.
                // Planned, that is settled, and the BIND would have Jena hash the sequence: read ?seq itself.
                Var u = Var.alloc(pf.getSubjectArgs().getArg());
                Op filter = sub instanceof OpFilter ? sub : null;
                Op below = filter == null ? sub : ((OpFilter) filter).getSubOp();
                if (u.getVarName().startsWith(SparqlArrayRewriter.INTERNAL) && below instanceof OpExtend extend
                        && extend.getVarExprList().getExpr(u) != null && extend.getVarExprList().getExpr(u).isVariable()) {
                    Node seq = extend.getVarExprList().getExpr(u).asVar();
                    VarExprList others = new VarExprList(extend.getVarExprList());
                    others.remove(u);
                    Op in = others.isEmpty() ? extend.getSubOp() : OpExtend.create(extend.getSubOp(), others);
                    return new OpPropFunc(pf.getProperty(), new PropFuncArg(seq), pf.getObjectArgs(),
                            filter == null ? in : OpFilter.filterBy(((OpFilter) filter).getExprs(), in));
                }
            }
            if (is(pf, SeqVocab.MATCH) && Var.isVar(pf.getSubjectArgs().getArg())) {
                SequencePatterns.Read read = SequencePatterns.read(pf.getObjectArgs());
                if (read.bound() == null || bound != null) {
                    Op in = into(sub, pf.getSubjectArgs().getArg(), read.pattern());
                    if (in != null) {
                        if (read.bound() != null) {
                            bound.add(read.bound());
                        }
                        return in;
                    }
                }
            }
            return super.transform(pf, sub);
        }

        /** {@code op} with {@code pattern} for the object {@code seq} of its one triple; null when that is not its shape. */
        private Op into(Op op, Node seq, Node pattern) {
            if (op instanceof OpBGP bgp) {
                BasicPattern out = new BasicPattern();
                int found = 0;
                for (Triple t : bgp.getPattern()) {
                    if (t.getSubject().equals(seq) || t.getPredicate().equals(seq)) {
                        return null;
                    }
                    boolean here = t.getObject().equals(seq);
                    found += here ? 1 : 0;
                    out.add(here ? Triple.create(t.getSubject(), t.getPredicate(), pattern) : t);
                }
                return found == 1 ? new OpBGP(out) : null;
            }
            if (op instanceof OpSequence sequence) {
                List<Op> elements = new ArrayList<>(sequence.getElements());
                for (int i = elements.size() - 1; i >= 0; i--) {
                    Op in = into(elements.get(i), seq, pattern);
                    if (in != null) {
                        elements.set(i, in);
                        return sequence(elements);
                    }
                }
                return null;
            }
            if (op instanceof OpPropFunc || op instanceof OpExtend) {
                Op1Parts parts = parts(op);
                Op in = into(parts.sub, seq, pattern);
                return in == null ? null : parts.copy(in);
            }
            return null;
        }

        private record Op1Parts(org.apache.jena.sparql.algebra.op.Op1 op, Op sub) {
            Op copy(Op in) {
                return op.copy(in);
            }
        }

        private static Op1Parts parts(Op op) {
            org.apache.jena.sparql.algebra.op.Op1 one = (org.apache.jena.sparql.algebra.op.Op1) op;
            return new Op1Parts(one, one.getSubOp());
        }

        @Override
        public Op transform(OpSequence sequence, List<Op> elements) {
            return sequence(elements);
        }

        /** A sequence, its neighbouring graph patterns made one, as they were written: planned together. */
        private static Op sequence(List<Op> elements) {
            List<Op> out = new ArrayList<>();
            boolean merged = false;
            for (Op e : elements) {
                Op last = out.isEmpty() ? null : out.get(out.size() - 1);
                if (e instanceof OpBGP b && last instanceof OpBGP a
                        && (SeqTerms.holdsPattern(a.getPattern()) || SeqTerms.holdsPattern(b.getPattern()))) {
                    BasicPattern both = new BasicPattern(a.getPattern());
                    both.addAll(b.getPattern());
                    out.set(out.size() - 1, new OpBGP(both));
                    merged = true;
                } else {
                    out.add(e);
                }
            }
            if (merged && out.size() == 1) {
                return out.get(0);
            }
            OpSequence s = OpSequence.create();
            out.forEach(s::add);
            return s;
        }

        @Override
        public Op transform(OpLateral lateral, Op left, Op right) {
            // Each row puts its values in the right side before it runs, in a property function's arguments
            // but not inside a term: it is folded then (foldNow).
            return super.transform(lateral, left, lateral.getRight());
        }
    }
}
