package com.ebremer.beakgraph.rdfarray;

import java.util.ArrayList;
import java.util.List;
import org.apache.jena.query.Query;
import org.apache.jena.query.QueryParseException;
import org.apache.jena.sparql.algebra.walker.Walker;
import org.apache.jena.sparql.core.Var;
import org.apache.jena.sparql.core.VarExprList;
import org.apache.jena.sparql.expr.Expr;
import org.apache.jena.sparql.expr.ExprFunctionOp;
import org.apache.jena.sparql.expr.ExprVisitorBase;
import org.apache.jena.sparql.lang.SPARQLParser;
import org.apache.jena.sparql.lang.arq.ParserARQ;
import org.apache.jena.sparql.pfunction.PropertyFunctionRegistry;
import org.apache.jena.sparql.syntax.ElementBind;
import org.apache.jena.sparql.syntax.ElementFilter;
import org.apache.jena.sparql.syntax.ElementPathBlock;
import org.apache.jena.sparql.syntax.ElementSubQuery;
import org.apache.jena.sparql.syntax.ElementVisitorBase;
import org.apache.jena.sparql.syntax.ElementWalker;
import org.apache.jena.vocabulary.RDF;
import org.apache.jena.vocabulary.RDFS;

/**
 * Stock Jena's SPARQL parser with SPARQL-array before it ({@link SparqlArrayRewriter}). A query without
 * SPARQL-array goes to the stock parser as it is written.
 */
final class ParserSparqlArray extends SPARQLParser {

    private final SPARQLParser stock;

    /** @param stock the parser registered for the syntax before this one */
    ParserSparqlArray(SPARQLParser stock) {
        this.stock = stock;
    }

    @Override
    protected Query parse$(Query query, String text) throws QueryParseException {
        String rewritten;
        try {
            rewritten = SparqlArrayRewriter.rewrite(text, ParserSparqlArray::takesArguments);
        } catch (SparqlArrayRewriter.NotUnderstood e) {
            // Wrong, as Jena will say, or a form of ARQ's the rewriter does not know. A collection in such a
            // query would be read as a list and find nothing, so it is refused, not answered wrong.
            Query q = stock.parse(query, text);
            if (holdsList(q)) {
                throw new QueryParseException("SPARQL-array: this query has a collection, ( ... ), and a form of SPARQL "
                        + "that BeakGraph does not read with sequences; -rdfarray false reads collections as lists", -1, -1);
            }
            return q;
        } catch (StackOverflowError e) {
            throw new QueryParseException("SPARQL-array: the query is nested too deeply", -1, -1);
        }
        if (rewritten == null) {
            return stock.parse(query, text);
        }
        Query q = new ParserARQ().parse(query, rewritten);
        hideInternalVariables(q);
        return q;
    }

    /** Whether a collection beside this predicate is its arguments. BeakGraph reads rdfs:member as data, not as Jena's function. */
    private static boolean takesArguments(String predicate) {
        return !RDFS.member.getURI().equals(predicate) && PropertyFunctionRegistry.get().manages(predicate);
    }

    /** {@code SELECT *} and {@code DESCRIBE *} do not show the variables the rewrite added: each becomes the list of the others. */
    private static void hideInternalVariables(Query query) {
        if (query.getQueryPattern() != null) {
            ElementWalker.walk(query.getQueryPattern(), new ElementVisitorBase() {
                @Override
                public void visit(ElementSubQuery el) {
                    hideInternalVariables(el.getQuery());
                }
            });
        }
        if (!query.isQueryResultStar() || query.isConstructType()) { // a template reads all its pattern binds
            return;
        }
        query.resetResultVars();
        VarExprList shown = query.getProject();
        List<Var> internal = new ArrayList<>();
        for (Var v : shown.getVars()) {
            if (v.getVarName().startsWith(SparqlArrayRewriter.INTERNAL)) {
                internal.add(v);
            }
        }
        if (!internal.isEmpty()) {
            internal.forEach(shown::remove);
            query.setQueryResultStar(false);
        }
    }

    /** Whether the query, read by stock Jena, holds a list a collection was read as. */
    static boolean holdsList(Query query) {
        boolean[] found = {false};
        if (query.isConstructType()) {
            found[0] = query.getConstructTemplate().getQuads().stream()
                    .anyMatch(q -> q.getPredicate().equals(RDF.Nodes.first) && q.getSubject().isBlank());
        }
        if (query.getQueryPattern() == null) {
            return found[0];
        }
        ElementVisitorBase visitor = new ElementVisitorBase() {
            @Override
            public void visit(ElementPathBlock el) {
                el.patternElts().forEachRemaining(t -> found[0] |= RDF.Nodes.first.equals(t.getPredicate())
                        && Var.isBlankNodeVar(t.getSubject()));
            }

            @Override
            public void visit(ElementSubQuery el) {
                found[0] |= holdsList(el.getQuery());
            }

            @Override
            public void visit(ElementFilter el) {
                inExists(el.getExpr());
            }

            @Override
            public void visit(ElementBind el) {
                inExists(el.getExpr());
            }

            private void inExists(Expr e) {
                ElementVisitorBase here = this;
                Walker.walk(e, new ExprVisitorBase() {
                    @Override
                    public void visit(ExprFunctionOp exists) {
                        ElementWalker.walk(exists.getElement(), here);
                    }
                });
            }
        };
        ElementWalker.walk(query.getQueryPattern(), visitor);
        return found[0];
    }
}
