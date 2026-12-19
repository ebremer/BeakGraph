package com.ebremer.beakgraph.hdf5.jena;

import com.ebremer.beakgraph.core.BeakGraph;
import org.apache.jena.sparql.ARQInternalErrorException;
import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.algebra.op.*;
import org.apache.jena.sparql.core.BasicPattern;
import org.apache.jena.sparql.core.Substitute;
import org.apache.jena.sparql.engine.ExecutionContext;
import org.apache.jena.sparql.engine.QueryIterator;
import org.apache.jena.sparql.engine.iterator.QueryIterFilterExpr;
import org.apache.jena.sparql.engine.iterator.QueryIterPeek;
import org.apache.jena.sparql.engine.iterator.QueryIterRoot;
import org.apache.jena.sparql.engine.main.OpExecutor;
import org.apache.jena.sparql.engine.main.OpExecutorFactory;
import org.apache.jena.sparql.engine.main.QC;
import org.apache.jena.sparql.engine.optimizer.reorder.ReorderProc;
import org.apache.jena.sparql.engine.optimizer.reorder.ReorderTransformation;
import org.apache.jena.sparql.expr.Expr;
import org.apache.jena.sparql.expr.ExprList;
import org.apache.jena.sparql.algebra.optimize.TransformFilterPlacement;

/**
 * BeakGraph's {@link OpExecutor}. When the active graph is a {@link BeakGraph}
 * it intercepts these algebra shapes; everything else runs through Jena's
 * default executor unchanged:
 * <ol>
 * <li>{@code OpGraph} with a variable graph over a BGP, or over BGPs under
 *     filters, optionals and unions: {@link GraphVarBG} walks the dataset's
 *     named graphs on ids, where Jena executes the block anew for each
 *     graph.</li>
 * <li>{@code OpDistinct} over the top-level root input: {@link DistinctTermFastPath}
 *     answers {@code SELECT DISTINCT ?p} / {@code ?s} / {@code ?g}-style queries
 *     from the per-graph index levels when the shape allows it.</li>
 * <li>{@code OpGroup} over the root input: {@link AggregateCountFastPath}
 *     answers {@code COUNT} aggregates over {@code { ?s ?p ?o }} - of one
 *     graph or of every named graph, whole or grouped by graph or predicate
 *     - from index structure; and {@link GroupOnIds} computes any other
 *     group over patterns the id-level engine reads on the rows' ids, in
 *     the threads that read them.</li>
 * <li>{@code OpBGP}, bare or under an {@code OpFilter}: the statistics-based
 *     reorder ({@link BeakGraph#getReorderTransform()}) against the peeked
 *     first binding, then filter placement, with each placed filter's
 *     expressions handed to {@link PatternMatchBG} as pushdown hints by the
 *     plain executor below.</li>
 * </ol>
 *
 * <p>History: an earlier version intercepted OpDistinct ("SELECT DISTINCT ?p
 * { ?s ?p ?o }") and streamed the dictionary's per-position id lists instead
 * of executing the query. That was removed as unsound: the columnar lists are
 * file-global (they span every named graph, including the VoID metadata
 * graph, so default-graph queries over-reported terms), any FILTER wrapped
 * around the pattern was silently dropped, DISTINCT ?g included the default
 * graph, and the incoming iterator (join semantics) was discarded. The
 * DistinctTermFastPath route reads the PER-GRAPH index levels (GPOS
 * predicates / GSPO subjects) and fires only on the exact algebra shape it
 * can answer.
 *
 * @author erich
 */
public class OpExecutorBG extends OpExecutor {
        
    public final static OpExecutorFactory opExecFactoryBG = new OpExecutorFactory() {
        @Override
        public OpExecutor create(ExecutionContext execCxt) {
            return new OpExecutorBG(execCxt);
        }
    };

    /** BGPs whose triple order the reorder transform changed - tests pin that a route plans, not just solves. */
    public static final java.util.concurrent.atomic.AtomicLong REORDERS = new java.util.concurrent.atomic.AtomicLong();

    private final boolean isForBeakGraph;

    public OpExecutorBG(ExecutionContext execCtx) {
        super(execCtx);
        isForBeakGraph = execCtx.getActiveGraph() instanceof BeakGraph;
    }

    @Override
    protected QueryIterator execute(OpDistinct opDistinct, QueryIterator input) {
        // Only the plain top-level execution shape (the engine's single-binding root
        // iterator) is eligible; a joined/nested input keeps normal semantics. The
        // peek wrapper lets the fast path inspect the root binding without consuming
        // it, so declining costs nothing - the wrapper simply becomes the input.
        if (isForBeakGraph && input instanceof QueryIterRoot) {
            QueryIterPeek peek = QueryIterPeek.create(input, execCxt);
            QueryIterator fast = DistinctTermFastPath.tryExecute(opDistinct, peek, execCxt);
            if (fast != null) {
                return fast;
            }
            input = peek;
        }
        return super.execute(opDistinct, input);
    }

    @Override
    protected QueryIterator execute(OpConditional opCondition, QueryIterator input) {
        // OPTIONAL { ?s <p> ?o } over many rows: the pattern read once into a table, not looked up per row.
        if (isForBeakGraph) {
            OptionalHashJoin.Shape shape = OptionalHashJoin.shape(opCondition.getRight(), execCxt);
            if (shape != null) {
                return OptionalHashJoin.execute(exec(opCondition.getLeft(), input), opCondition.getRight(), shape, execCxt);
            }
        }
        return super.execute(opCondition, input);
    }

    @Override
    protected QueryIterator execute(OpGroup opGroup, QueryIterator input) {
        // Whole-graph COUNT aggregates over {?s ?p ?o} answered from index structure
        // (same eligibility rules as the DISTINCT fast path above).
        if (isForBeakGraph && input instanceof QueryIterRoot) {
            QueryIterPeek peek = QueryIterPeek.create(input, execCxt);
            QueryIterator fast = AggregateCountFastPath.tryExecute(opGroup, peek, execCxt);
            if (fast != null) {
                return fast;
            }
            // Any other group whose rows the id-level engine reads: grouped and
            // aggregated on ids, by the threads that read them.
            fast = GroupOnIds.tryExecute(opGroup, peek, execCxt);
            if (fast != null) {
                return fast;
            }
            input = peek;
        }
        return super.execute(com.ebremer.beakgraph.rdfarray.SeqOrder.withSequences(opGroup), input);
    }

    @Override
    protected QueryIterator execute(OpGraph opGraph, QueryIterator input) {
        // GRAPH ?g { ... }: one id-level walk over the named graphs, where Jena
        // executes the block anew for each of them (GraphVarBG says which
        // blocks; the rest, and a binding that holds ?g already, stay Jena's).
        if (isForBeakGraph) {
            QueryIterator walk = GraphVarBG.tryExecute(opGraph, input, execCxt, in -> super.execute(opGraph, in));
            if (walk != null) {
                return walk;
            }
        }
        return super.execute(opGraph, input);
    }

    @Override
    protected QueryIterator execute(OpFilter opFilter, QueryIterator input) {
        if (!isForBeakGraph) {
            return super.execute(opFilter, input);
        }
        if (OpBGP.isBGP(opFilter.getSubOp())) {
            BeakGraph graph = (BeakGraph)execCxt.getActiveGraph();
            OpBGP opBGP = (OpBGP)opFilter.getSubOp();
            return executeBGP(graph, opBGP, input, opFilter.getExprs(), execCxt);
        }
        return super.execute(opFilter, input);
    }

    @Override
    protected QueryIterator execute(org.apache.jena.sparql.algebra.op.OpOrder opOrder, QueryIterator input) {
        // As OpExecutor's, in an order that has a place for sequences (SeqOrder).
        return org.apache.jena.sparql.engine.iterator.QueryIterSort.create(exec(opOrder.getSubOp(), input),
                com.ebremer.beakgraph.rdfarray.SeqOrder.comparator(opOrder.getConditions(), execCxt), execCxt);
    }

    @Override
    protected QueryIterator execute(org.apache.jena.sparql.algebra.op.OpTopN opTop, QueryIterator input) {
        boolean distinct = opTop.getSubOp() instanceof OpDistinct;
        Op sub = distinct ? ((OpDistinct) opTop.getSubOp()).getSubOp() : opTop.getSubOp();
        return org.apache.jena.sparql.engine.iterator.QueryIterTopN.create(exec(sub, input),
                com.ebremer.beakgraph.rdfarray.SeqOrder.comparator(opTop.getConditions(), execCxt), opTop.getLimit(), distinct, execCxt);
    }

    @Override
    protected QueryIterator execute(org.apache.jena.sparql.algebra.op.OpMinus opMinus, QueryIterator input) {
        // As OpExecutor's, which does not see the variables inside a sequence pattern: MINUS compares on those too.
        java.util.Set<org.apache.jena.sparql.core.Var> common = org.apache.jena.sparql.algebra.OpVars.visibleVars(
                com.ebremer.beakgraph.rdfarray.SeqAlgebra.exposed(opMinus.getLeft()));
        common.retainAll(org.apache.jena.sparql.algebra.OpVars.visibleVars(
                com.ebremer.beakgraph.rdfarray.SeqAlgebra.exposed(opMinus.getRight())));
        QueryIterator left = exec(opMinus.getLeft(), input);
        QueryIterator right = exec(opMinus.getRight(), root());
        return org.apache.jena.sparql.engine.iterator.QueryIterMinus.create(left, right, common, execCxt);
    }

    @Override
    protected QueryIterator execute(org.apache.jena.sparql.algebra.op.OpPropFunc opPropFunc, QueryIterator input) {
        // A sequence pattern that was not folded into its graph pattern when the query was planned: inside
        // a LATERAL, whose rows put their values in it first.
        if (isForBeakGraph) {
            com.ebremer.beakgraph.rdfarray.SeqAlgebra.Folded folded = com.ebremer.beakgraph.rdfarray.SeqAlgebra.foldNow(opPropFunc);
            if (folded != null) {
                return exec(folded.op(), folded.bound() == null ? input
                        : new org.apache.jena.sparql.engine.iterator.QueryIterConvert(input, b ->
                                org.apache.jena.sparql.engine.binding.BindingFactory.builder(b).addAll(folded.bound()).build(), execCxt));
            }
        }
        return super.execute(opPropFunc, input);
    }

    @Override
    protected QueryIterator execute(OpBGP opBGP, QueryIterator input) {
        if ( !isForBeakGraph ) {
            if (com.ebremer.beakgraph.core.lib.SeqTerms.holdsPattern(opBGP.getPattern())) {
                // A graph of the dataset that is not a BeakGraph: Jena's matcher does not know sequence patterns.
                return com.ebremer.beakgraph.rdfarray.SequencePatterns.solve(execCxt.getActiveGraph(), opBGP.getPattern(), input, execCxt);
            }
            return super.execute(opBGP, input);
        }
        BeakGraph graph = (BeakGraph)execCxt.getActiveGraph() ;
        return executeBGP(graph, opBGP, input, null, execCxt);
    }
    
    private static QueryIterator executeBGP(BeakGraph graph, OpBGP opBGP, QueryIterator input, ExprList exprs, ExecutionContext execCxt) {
        return optimizeExecuteTriples(graph, input, opBGP.getPattern(), exprs, execCxt) ;
    }
    
    /**
     * The BG plan for one BGP: reorder most-selective-first (VoID statistics,
     * or Jena's fixed heuristic) against the peeked first binding, then the
     * id-level solver, with the filter's exprs placed as pushdown hints.
     * Shared with {@link StageGeneratorDirectorBG}, the entry point for BGPs
     * that do not come through this executor.
     */
    static QueryIterator optimizeExecuteTriples(BeakGraph graph, QueryIterator input, BasicPattern pattern, ExprList exprs, ExecutionContext execCxt) {
        if (!input.hasNext()) {
            return input;
        }
        boolean sequences = com.ebremer.beakgraph.core.lib.SeqTerms.holdsPattern(pattern);
        if (sequences && PatternMatchBG.delegateSequences()) {
            // A sequence pattern by layer A (RDFARRY.md §3.7): the whole BGP to
            // the term-level solver (SequencePatterns.solve), in written order, the filters after it.
            return PatternMatchBG.delegate(graph, pattern, input, exprs, execCxt);
        }
        if ( pattern.size() >= 2 ) {
            ReorderTransformation transform = graph.getReorderTransform();
            if ( transform != null ) {
                QueryIterPeek peek = QueryIterPeek.create(input, execCxt);
                input = peek;
                pattern = reorder(pattern, peek, transform) ;
            }
        }
        if ( exprs == null ) {
            return PatternMatchBG.execute(graph, pattern, input, exprs, execCxt);
        }
        if (sequences && PatternMatchBG.mayLeaveUnbound(graph)) {
            // A sequence pattern over a store with empty slots (RDFARRY.md §3.7):
            // the order is free - a bound variable is compatible with a slot, so
            // the patterns join alike in any order - but a variable a slot left
            // unbound may be bound by a later pattern, and a filter placed
            // between them would see it unbound. The filters run after the whole
            // BGP, and are its range hints inside it.
            QueryIterator it = PatternMatchBG.execute(graph, pattern, input, exprs, execCxt);
            for (Expr e : exprs) {
                it = new QueryIterFilterExpr(it, e, execCxt);
            }
            return it;
        }
        Op op = TransformFilterPlacement.transform(exprs, pattern);
        return plainExecute(op, input, execCxt) ;
    }
    
    static BasicPattern reorder(BasicPattern pattern, QueryIterPeek peek, ReorderTransformation transform) {
        if (transform!=null) {     
            if (!peek.hasNext()) {
                throw new ARQInternalErrorException("Peek iterator is already empty");
            }
            BasicPattern pattern2 = Substitute.substitute(pattern, peek.peek());
            ReorderProc proc = transform.reorderIndexes(pattern2);
            BasicPattern reordered = proc.reorder(pattern);
            if (!reordered.getList().equals(pattern.getList())) {
                REORDERS.incrementAndGet();
            }
            pattern = reordered;
        }
        return pattern;
    }
    
    private static QueryIterator plainExecute(Op op, QueryIterator input, ExecutionContext execCxt) {
        // The placed plan runs on a plain (non-reordering) executor whose
        // OpFilter override hands each filter's exprs to the BGP it wraps. That
        // matters because placement happens AFTER the BG reorder: moving the
        // triple that binds the filtered variable first turns
        // (filter e (bgp t1 t2)) into (sequence (filter e (bgp t1)) (bgp t2)),
        // and the former "outermost filter rides on the factory" design saw an
        // OpSequence there and passed null - losing the range pushdown and the
        // geof:sfIntersects index seeding exactly when the statistics said the
        // geometry triple was the selective one (BG-58).
        ExecutionContext ec = ExecutionContext.copyChangeExecutor(execCxt, OpExecutorPlainFactoryBeak.INSTANCE);
        return QC.execute(op, input, ec) ;
    }

    private static final class OpExecutorPlainFactoryBeak implements OpExecutorFactory {
        static final OpExecutorPlainFactoryBeak INSTANCE = new OpExecutorPlainFactoryBeak();

        @Override
        public OpExecutor create(ExecutionContext execCxt) {
            return new OpExecutorPlainBeak(execCxt) ;
        }
    }

    private static class OpExecutorPlainBeak extends OpExecutor {

        OpExecutorPlainBeak(ExecutionContext execCxt) {
            super(execCxt);
        }

        @Override
        protected QueryIterator execute(OpFilter opFilter, QueryIterator input) {
            if (execCxt.getActiveGraph() instanceof BeakGraph graph && OpBGP.isBGP(opFilter.getSubOp())) {
                BasicPattern bgp = ((OpBGP) opFilter.getSubOp()).getPattern();
                QueryIterator qIter = PatternMatchBG.execute(graph, bgp, input, opFilter.getExprs(), execCxt);
                // As OpExecutor.execute(OpFilter): the exprs stay in the plan as
                // the verification stage - what PatternMatchBG received is hints.
                for (Expr expr : opFilter.getExprs()) {
                    qIter = new QueryIterFilterExpr(qIter, expr, execCxt);
                }
                return qIter;
            }
            return super.execute(opFilter, input);
        }

        @Override
        protected QueryIterator execute(OpBGP opBGP, QueryIterator input) {
            if (execCxt.getActiveGraph() instanceof BeakGraph graph) {
                return PatternMatchBG.execute(graph, opBGP.getPattern(), input, null, execCxt);
            }
            return super.execute(opBGP, input) ;
        }
    }
}
