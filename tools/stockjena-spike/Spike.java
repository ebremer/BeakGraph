import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Collectors;

import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.graph.Node_Ext;
import org.apache.jena.graph.Triple;
import org.apache.jena.query.*;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFDataMgr;
import org.apache.jena.riot.RDFFormat;
import org.apache.jena.riot.RDFParser;
import org.apache.jena.riot.RDFParserRegistry;
import org.apache.jena.riot.ReaderRIOTFactory;
import org.apache.jena.riot.ResultSetMgr;
import org.apache.jena.riot.resultset.ResultSetLang;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.DatasetGraphFactory;
import org.apache.jena.sparql.core.Var;
import org.apache.jena.sparql.engine.ExecutionContext;
import org.apache.jena.sparql.engine.QueryIterator;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.engine.binding.BindingFactory;
import org.apache.jena.sparql.engine.iterator.QueryIterPlainWrapper;
import org.apache.jena.sparql.expr.ExprEvalException;
import org.apache.jena.sparql.expr.ExprList;
import org.apache.jena.sparql.expr.NodeValue;
import org.apache.jena.sparql.function.FunctionBase;
import org.apache.jena.sparql.function.FunctionRegistry;
import org.apache.jena.sparql.pfunction.PropFuncArg;
import org.apache.jena.sparql.pfunction.PropertyFunctionRegistry;
import org.apache.jena.sparql.pfunction.PFuncSimpleAndList;
import org.apache.jena.sparql.util.IsoMatcher;
import org.apache.jena.sys.JenaSystem;

/**
 * Spike: rdf-array's sequence term on STOCK Jena 6.3.0, through its extension points only.
 * Each check prints OK, or what stock Jena does instead.
 */
public class Spike {

    static final String FN = "urn:x-beakgraph:fn#";
    static final String P = "PREFIX : <http://ex/> PREFIX bg: <" + FN + "> ";

    // ---- The term, on stock Node_Ext -------------------------------------------------

    /** The empty slot: a node of its own, so that a List<Node> can hold it. */
    static final class UndefNode extends Node_Ext<String> {
        static final UndefNode UNDEF = new UndefNode();
        private UndefNode() { super("undef"); }
        @Override public boolean isConcrete() { return true; }
        @Override public String toString() { return "undef"; }
        @Override public String toString(org.apache.jena.shared.PrefixMapping pm) { return toString(); }
    }

    /** A sequence: Node_Ext over its elements, equal by value (Node_Ext compares get()). */
    static final class SeqNode extends Node_Ext<List<Node>> {
        SeqNode(List<Node> elements) { super(elements); }   // no copy: a store's lazy list fits
        List<Node> elements() { return get(); }
        @Override public boolean isConcrete() {
            for (Node n : get()) if (!n.isConcrete()) return false;
            return true;
        }
        @Override public String toString() {
            return get().stream().map(Node::toString).collect(Collectors.joining(" ", "( ", " )"));
        }
        @Override public String toString(org.apache.jena.shared.PrefixMapping pm) { return toString(); }
    }

    static Node seq(Node... elements) { return new SeqNode(List.of(elements)); }
    static Node i(int v) { return NodeFactory.createLiteralDT(Integer.toString(v), org.apache.jena.datatypes.xsd.XSDDatatype.XSDinteger); }
    static Node iri(String s) { return NodeFactory.createURI("http://ex/" + s); }

    // ---- Functions and property functions (stock registries) -----------------------

    /** bg:seq(e1, e2, ...): SEQ(...). bg:undef stands for an empty slot. */
    public static class FnSeq extends FunctionBase {
        @Override public void checkBuild(String uri, ExprList args) {}
        @Override public NodeValue exec(List<NodeValue> args) {
            List<Node> elts = new ArrayList<>();
            for (NodeValue nv : args) {
                Node n = nv.asNode();
                elts.add(n.isURI() && n.getURI().equals(FN + "undef") ? UndefNode.UNDEF : n);
            }
            return NodeValue.makeNode(new SeqNode(elts));
        }
    }

    /** bg:seqlen(s): SEQLEN(s). */
    public static class FnSeqLen extends FunctionBase {
        @Override public void checkBuild(String uri, ExprList args) {}
        @Override public NodeValue exec(List<NodeValue> args) {
            if (!(args.get(0).asNode() instanceof SeqNode s)) throw new ExprEvalException("not a sequence");
            return NodeValue.makeInteger(s.elements().size());
        }
    }

    /** ?s bg:members (?x ?i): UNNEST(?s AS ?x AT ?i); a slot leaves ?x unbound. */
    public static class PfMembers extends PFuncSimpleAndList {
        @Override public QueryIterator execEvaluated(Binding binding, Node subject, Node predicate,
                                                     PropFuncArg object, ExecutionContext execCxt) {
            List<Binding> out = new ArrayList<>();
            if (subject instanceof SeqNode s) {
                Var x = Var.alloc(object.getArg(0));
                Var at = Var.alloc(object.getArg(1));
                int pos = 1;
                for (Node e : s.elements()) {
                    var b = BindingFactory.builder(binding);
                    if (!(e instanceof UndefNode)) b.add(x, e);
                    b.add(at, NodeValue.makeInteger(pos++).asNode());
                    out.add(b.build());
                }
            }
            return QueryIterPlainWrapper.create(out.iterator(), execCxt);
        }
    }

    /**
     * ?s bg:match (e1 e2 ...): the sequence pattern ( e1 e2 ... ), each ei a term, a variable,
     * or bg:gap for "..." (any run). A variable at a slot stays unbound.
     */
    public static class PfMatch extends PFuncSimpleAndList {
        @Override public QueryIterator execEvaluated(Binding binding, Node subject, Node predicate,
                                                     PropFuncArg object, ExecutionContext execCxt) {
            List<Binding> out = new ArrayList<>();
            if (subject instanceof SeqNode s)
                match(object.getArgList(), 0, s.elements(), 0, BindingFactory.builder(binding).build(), out);
            return QueryIterPlainWrapper.create(out.iterator(), execCxt);
        }
        static void match(List<Node> pat, int i, List<Node> data, int j, Binding b, List<Binding> out) {
            if (i == pat.size()) { if (j == data.size()) out.add(b); return; }
            Node p = pat.get(i);
            if (p.isURI() && p.getURI().equals(FN + "gap")) {
                for (int k = j; k <= data.size(); k++) match(pat, i + 1, data, k, b, out);
                return;
            }
            if (j == data.size()) return;
            Node d = data.get(j);
            if (p.isVariable()) {
                Var v = Var.alloc(p);
                Node bound = b.get(v);
                if (d instanceof UndefNode) { if (bound == null) match(pat, i + 1, data, j + 1, b, out); return; }
                if (bound != null) { if (bound.equals(d)) match(pat, i + 1, data, j + 1, b, out); return; }
                match(pat, i + 1, data, j + 1, BindingFactory.binding(b, v, d), out);
            } else if (p.equals(d)) {
                match(pat, i + 1, data, j + 1, b, out);
            }
        }
    }

    // ---- The checks --------------------------------------------------------------------

    static int failures = 0;

    interface Check { String run() throws Exception; }

    static void check(String name, Check c) {
        String result;
        try {
            result = c.run();
        } catch (Throwable t) {
            String msg = String.valueOf(t.getMessage());
            result = "THROWS " + t.getClass().getSimpleName() + ": " + msg.lines().findFirst().orElse("");
        }
        if (!result.startsWith("OK")) failures++;
        System.out.printf("%-58s %s%n", name, result);
    }

    static List<String> select(DatasetGraph dsg, String q) {
        List<String> rows = new ArrayList<>();
        try (QueryExecution qe = QueryExecution.dataset(DatasetFactory.wrap(dsg)).query(QueryFactory.create(P + q, Syntax.syntaxARQ)).build()) {
            ResultSet rs = qe.execSelect();
            while (rs.hasNext()) {
                var qs = rs.next();
                List<String> cells = new ArrayList<>();
                rs.getResultVars().forEach(v -> cells.add(v + "=" + (qs.get(v) == null ? "-" : fmt(qs.get(v).asNode()))));
                rows.add(String.join(" ", cells));
            }
        } catch (Exception e) {
            throw e;
        }
        return rows;
    }

    static String fmt(Node n) {
        if (n == null) return "-";
        if (n instanceof SeqNode q) return q.elements().stream().map(Spike::fmt).collect(Collectors.joining(" ", "( ", " )"));
        if (n instanceof UndefNode) return "undef";
        if (n.isLiteral()) return n.getLiteralLexicalForm();
        if (n.isBlank()) return "_:" + n.getBlankNodeLabel();
        return n.toString();
    }

    static String expect(List<String> got, List<String> want) {
        return got.equals(want) ? "OK" : "GOT " + got + " WANT " + want;
    }

    public static void main(String[] a) throws Exception {
        JenaSystem.init();
        FunctionRegistry.get().put(FN + "seq", FnSeq.class);
        FunctionRegistry.get().put(FN + "seqlen", FnSeqLen.class);
        PropertyFunctionRegistry.get().put(FN + "members", PfMembers.class);
        PropertyFunctionRegistry.get().put(FN + "match", PfMatch.class);

        DatasetGraph dsg = DatasetGraphFactory.create();
        Node b = NodeFactory.createBlankNode("b1");
        dsg.getDefaultGraph().add(Triple.create(iri("a"), iri("p"), seq(i(1), i(2), i(3))));
        dsg.getDefaultGraph().add(Triple.create(iri("b"), iri("p"), seq(i(1), UndefNode.UNDEF, i(3))));
        dsg.getDefaultGraph().add(Triple.create(iri("c"), iri("p"), seq(seq(i(1)), b)));
        dsg.getDefaultGraph().add(Triple.create(iri("d"), iri("p"), i(7)));
        Graph g = dsg.getDefaultGraph();

        System.out.println("== The term in a stock in-memory graph");
        check("graph.contains(s, p, equal sequence)", () -> g.contains(iri("a"), iri("p"), seq(i(1), i(2), i(3))) ? "OK" : "not found");
        check("graph.find(ANY, ANY, equal nested sequence)", () -> g.find(Node.ANY, Node.ANY, seq(seq(i(1)), b)).hasNext() ? "OK" : "not found");

        System.out.println("== SPARQL through stock registries");
        check("SELECT ?o: sequence terms come back", () -> expect(select(dsg, "SELECT ?o { :a :p ?o }"), List.of("o=( 1 2 3 )")));
        check("FILTER(?o = bg:seq(1,2,3))  [= on Node_Ext]", () -> expect(select(dsg, "SELECT ?s { ?s :p ?o FILTER(?o = bg:seq(1,2,3)) }"), List.of("s=http://ex/a")));
        check("FILTER(sameTerm(?o, bg:seq(1, bg:undef, 3)))", () -> expect(select(dsg, "SELECT ?s { ?s :p ?o FILTER(sameTerm(?o, bg:seq(1, bg:undef, 3))) }"), List.of("s=http://ex/b")));
        check("bg:seqlen(?o)  [SEQLEN]", () -> expect(select(dsg, "SELECT ?n { :b :p ?o BIND(bg:seqlen(?o) AS ?n) }"), List.of("n=3")));
        check("?o bg:members (?x ?i)  [UNNEST, slot unbound]", () -> expect(select(dsg, "SELECT ?x ?i { :b :p ?o . ?o bg:members (?x ?i) }"),
                List.of("x=1 i=1", "x=- i=2", "x=3 i=3")));
        check("LATERAL { ?o bg:members (?x ?i) }  [UNNEST shape]", () -> expect(select(dsg, "SELECT ?x { :a :p ?o LATERAL { ?o bg:members (?x ?i) FILTER(?i = 2) } }"), List.of("x=2")));
        check("?o bg:match (1 ?x 3)  [pattern, slot]", () -> expect(select(dsg, "SELECT ?s ?x { ?s :p ?o . ?o bg:match (1 ?x 3) } ORDER BY ?s"),
                List.of("s=http://ex/a x=2", "s=http://ex/b x=-")));
        check("?o bg:match (1 bg:gap)  [gap ...]", () -> expect(select(dsg, "SELECT ?s { ?s :p ?o . ?o bg:match (1 bg:gap) } ORDER BY ?s"),
                List.of("s=http://ex/a", "s=http://ex/b")));
        check("pattern then FILTER(?x > 1)  [filter placement]", () -> expect(select(dsg, "SELECT ?s { ?s :p ?o . ?o bg:match (1 ?x 3) FILTER(?x > 1) }"), List.of("s=http://ex/a")));
        check("pattern then FILTER(!BOUND(?x))  [unbound at slot]", () -> expect(select(dsg, "SELECT ?s { ?s :p ?o . ?o bg:match (1 ?x 3) FILTER(!BOUND(?x)) }"), List.of("s=http://ex/b")));
        check("pattern then OPTIONAL binding ?x  [slot var later]", () -> expect(select(dsg,
                "SELECT ?s ?x { ?s :p ?o . ?o bg:match (1 ?x 3) OPTIONAL { BIND(9 AS ?x) } } ORDER BY ?s"),
                List.of("s=http://ex/a x=2", "s=http://ex/b x=9")));
        check("DISTINCT ?o over sequences", () -> select(dsg, "SELECT DISTINCT ?o { ?s :p ?o }").size() == 4 ? "OK" : "wrong count");
        check("GROUP BY ?o", () -> select(dsg, "SELECT ?o (COUNT(*) AS ?c) { ?s :p ?o } GROUP BY ?o").size() == 4 ? "OK" : "wrong count");
        check("ORDER BY ?o (sequences and a literal)", () -> select(dsg, "SELECT ?o { ?s :p ?o } ORDER BY ?o").size() == 4 ? "OK (no crash; order is stock's, not rdf-array's)" : "wrong count");
        check("ORDER BY ?o (sequences only)", () -> "OK " + String.join(", ", select(dsg, "SELECT ?o { ?s :p ?o FILTER(?o != 7) } ORDER BY ?o")));
        check("FILTER(?o < bg:seq(2))  [< on sequences]", () -> expect(select(dsg, "SELECT ?s { ?s :p ?o FILTER(?o < bg:seq(2)) } ORDER BY ?s"), List.of("s=http://ex/a", "s=http://ex/b")));
        check("CONSTRUCT { ?s :q ?o }  [sequence in output graph]", () -> {
            try (QueryExecution qe = QueryExecution.dataset(DatasetFactory.wrap(dsg)).query(P + "CONSTRUCT { ?s :q ?o } WHERE { ?s :p ?o }").build()) {
                long n = qe.execConstruct().size(); return n == 4 ? "OK" : "LOST TRIPLES: " + n + " of 4 written (only the literal one)";
            }
        });
        check("DESCRIBE :a", () -> {
            try (QueryExecution qe = QueryExecution.dataset(DatasetFactory.wrap(dsg)).query(P + "DESCRIBE :a").build()) {
                return qe.execDescribe().size() == 1 ? "OK" : "wrong size";
            }
        });

        System.out.println("== Writers and APIs that meet the term");
        ResultSetRewindable rs = ResultSetFactory.makeRewindable(
                QueryExecution.dataset(DatasetFactory.wrap(dsg)).query(P + "SELECT ?o { :b :p ?o }").build().execSelect());
        for (Lang lang : List.of(ResultSetLang.RS_JSON, ResultSetLang.RS_XML, ResultSetLang.RS_CSV, ResultSetLang.RS_TSV)) {
            check("results " + lang.getName(), () -> {
                rs.reset();
                ByteArrayOutputStream bout = new ByteArrayOutputStream();
                ResultSetMgr.write(bout, rs, lang);
                String s = bout.toString().replaceAll("\\s+", " ");
                return s.contains("undef") || s.contains("seq") ? "OK: " + s : "WRITES " + (s.length() > 90 ? s.substring(0, 90) + "..." : s);
            });
        }
        for (RDFFormat f : List.of(RDFFormat.NTRIPLES, RDFFormat.TURTLE_PRETTY, RDFFormat.TURTLE_BLOCKS)) {
            check("RDF writer " + f, () -> { RDFDataMgr.write(new ByteArrayOutputStream(), g, f); return "OK (wrote something)"; });
        }
        check("Model API: listStatements", () -> { Model m = ModelFactory.createModelForGraph(g); return m.listStatements().toList().size() == 4 ? "OK" : "wrong"; });
        check("IsoMatcher with a blank node inside a sequence", () -> {
            Graph g2 = org.apache.jena.sparql.graph.GraphFactory.createDefaultGraph();
            g2.add(Triple.create(iri("c"), iri("p"), seq(seq(i(1)), NodeFactory.createBlankNode("other"))));
            Graph g1 = org.apache.jena.sparql.graph.GraphFactory.createDefaultGraph();
            g1.add(Triple.create(iri("c"), iri("p"), seq(seq(i(1)), b)));
            return IsoMatcher.isomorphic(g1, g2) ? "OK" : "NOT isomorphic (blank node inside the term is not mapped)";
        });

        System.out.println("== Parsers through the stock registry");
        check("RDFParserRegistry: replace the Turtle reader", () -> {
            ReaderRIOTFactory stock = RDFParserRegistry.getFactory(Lang.TURTLE);
            boolean[] used = {false};
            RDFParserRegistry.registerLangTriples(Lang.TURTLE, (lang, profile) -> { used[0] = true; return stock.create(lang, profile); });
            try {
                RDFParser.fromString("<http://x> <http://p> 1 .", Lang.TURTLE).toGraph();
            } finally {
                RDFParserRegistry.registerLangTriples(Lang.TURTLE, stock);
            }
            return used[0] ? "OK (our factory is called)" : "stock factory still used";
        });
        check("Stock LangTurtleBase.triplesList overridable?", () -> {
            var m = org.apache.jena.riot.lang.LangTurtleBase.class.getDeclaredMethod("triplesList");
            return java.lang.reflect.Modifier.isFinal(m.getModifiers()) ? "final: the parser must be copied, not subclassed" : "OK";
        });

        System.out.println("== Fixes from outside Jena (part 2)");
        // ORDER BY: an OpExecutor of our own, set in the dataset's context, sorts with our comparator.
        DatasetGraph dsgFix = DatasetGraphFactory.wrap(g);
        org.apache.jena.sparql.engine.main.QC.setFactory(dsgFix.getContext(), SeqOpExecutor::new);
        check("ORDER BY ?o via our OpExecutor (dataset context)", () -> expect(
                select(dsgFix, "SELECT ?o { ?s :p ?o } ORDER BY ?o"),
                List.of("o=7", "o=( 1 undef 3 )", "o=( 1 2 3 )", "o=( ( 1 ) _:b1 )")));
        check("ORDER BY DESC(?o) LIMIT 2 (top N) via our OpExecutor", () -> expect(
                select(dsgFix, "SELECT ?o { ?s :p ?o } ORDER BY DESC(?o) LIMIT 2"),
                List.of("o=( ( 1 ) _:b1 )", "o=( 1 2 3 )")));
        // <: the algebra's E_LessThan replaced by a subclass that also compares sequences.
        check("< via an E_LessThan subclass (algebra transform)", () -> {
            Query q = QueryFactory.create(P + "SELECT ?s { ?s :p ?o FILTER(?o < bg:seq(2)) } ORDER BY ?s");
            org.apache.jena.sparql.algebra.Op op = org.apache.jena.sparql.algebra.Algebra.compile(q);
            op = org.apache.jena.sparql.algebra.Transformer.transform(new org.apache.jena.sparql.algebra.TransformCopy(),
                    new org.apache.jena.sparql.expr.ExprTransformCopy() {
                        @Override public org.apache.jena.sparql.expr.Expr transform(org.apache.jena.sparql.expr.ExprFunction2 f,
                                org.apache.jena.sparql.expr.Expr a1, org.apache.jena.sparql.expr.Expr a2) {
                            if (f instanceof org.apache.jena.sparql.expr.E_LessThan) return new SeqLessThan(a1, a2);
                            return super.transform(f, a1, a2);
                        }
                    }, op);
            List<String> rows = new ArrayList<>();
            QueryIterator it = org.apache.jena.sparql.algebra.Algebra.exec(op, dsg);
            while (it.hasNext()) rows.add("s=" + fmt(it.next().get(Var.alloc("s"))));
            return expect(rows, List.of("s=http://ex/a", "s=http://ex/b"));
        });
        // N-Triples: a NodeFormatterNT subclass that spells a sequence; NodeFormatterBase.format is not final.
        check("N-Triples via a NodeFormatterNT subclass", () -> {
            var fmtr = new SeqNodeFormatterNT();
            var w = new org.apache.jena.atlas.io.StringWriterI();
            g.find(iri("c"), Node.ANY, Node.ANY).forEach(t -> {
                fmtr.format(w, t.getSubject()); w.print(" "); fmtr.format(w, t.getPredicate()); w.print(" ");
                fmtr.format(w, t.getObject()); w.print(" .");
            });
            String s = w.toString();
            return s.contains("( ( \"1\"^^<http://www.w3.org/2001/XMLSchema#integer> ) _:") ? "OK " + s : "WROTE " + s;
        });

        System.out.println();
        System.out.println("checks not OK: " + failures);
    }

    // rdf-array's order (RDFARRY.md §3.3), enough for the spike: non-sequences first by stock's
    // order, then sequences element by element, a slot below every term, a proper prefix first.
    static int compareTerms(Node a, Node b) {
        boolean sa = a instanceof SeqNode, sb = b instanceof SeqNode;
        if (!sa && !sb) return org.apache.jena.sparql.util.NodeCmp.compareRDFTerms(a, b);
        if (sa != sb) return sa ? 1 : -1;
        List<Node> x = ((SeqNode) a).elements(), y = ((SeqNode) b).elements();
        for (int k = 0; k < Math.min(x.size(), y.size()); k++) {
            Node p = x.get(k), q = y.get(k);
            boolean up = p instanceof UndefNode, uq = q instanceof UndefNode;
            int c = (up || uq) ? (up == uq ? 0 : up ? -1 : 1)
                  : (p.isLiteral() && q.isLiteral()) ? NodeValue.compareAlways(NodeValue.makeNode(p), NodeValue.makeNode(q))
                  : compareTerms(p, q);
            if (c != 0) return c;
        }
        return Integer.compare(x.size(), y.size());
    }

    public static class SeqLessThan extends org.apache.jena.sparql.expr.E_LessThan {
        public SeqLessThan(org.apache.jena.sparql.expr.Expr a, org.apache.jena.sparql.expr.Expr b) { super(a, b); }
        @Override public NodeValue eval(NodeValue x, NodeValue y) {
            if (x.asNode() instanceof SeqNode && y.asNode() instanceof SeqNode)
                return NodeValue.booleanReturn(compareTerms(x.asNode(), y.asNode()) < 0);
            return super.eval(x, y);
        }
    }

    static class SeqOpExecutor extends org.apache.jena.sparql.engine.main.OpExecutor {
        SeqOpExecutor(ExecutionContext cxt) { super(cxt); }
        private QueryIterator sorted(List<org.apache.jena.query.SortCondition> conds, QueryIterator input, long limit) {
            List<Binding> rows = new ArrayList<>();
            input.forEachRemaining(rows::add);
            rows.sort((b1, b2) -> {
                for (var c : conds) {
                    Node n1 = eval(c.getExpression(), b1), n2 = eval(c.getExpression(), b2);
                    int r = (n1 == null || n2 == null) ? Boolean.compare(n1 != null, n2 != null) : compareTerms(n1, n2);
                    if (c.getDirection() == Query.ORDER_DESCENDING) r = -r;
                    if (r != 0) return r;
                }
                return 0;
            });
            if (limit >= 0 && rows.size() > limit) rows = rows.subList(0, (int) limit);
            return QueryIterPlainWrapper.create(rows.iterator(), execCxt);
        }
        private Node eval(org.apache.jena.sparql.expr.Expr e, Binding b) {
            try { return e.eval(b, execCxt).asNode(); } catch (ExprEvalException ex) { return null; }
        }
        @Override protected QueryIterator execute(org.apache.jena.sparql.algebra.op.OpOrder op, QueryIterator input) {
            return sorted(op.getConditions(), exec(op.getSubOp(), input), -1);
        }
        @Override protected QueryIterator execute(org.apache.jena.sparql.algebra.op.OpTopN op, QueryIterator input) {
            return sorted(op.getConditions(), exec(op.getSubOp(), input), op.getLimit());
        }
    }

    static class SeqNodeFormatterNT extends org.apache.jena.riot.out.NodeFormatterNT {
        @Override public void format(org.apache.jena.atlas.io.AWriter w, Node n) {
            if (n instanceof UndefNode) { w.print("undef"); return; }
            if (n instanceof SeqNode s) {
                w.print("(");
                for (Node e : s.elements()) { w.print(" "); format(w, e); }
                w.print(" )");
                return;
            }
            super.format(w, n);
        }
    }
}
