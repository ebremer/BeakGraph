/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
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
 * Changed for BeakGraph (STOCKJENA.md §2.6): adapted from Apache Jena 6.3.0's
 * org.apache.jena.riot.rowset.rw.RowSetWriterCSV, as the rdf-array branch of Jena changed it:
 * a sequence is one cell, ("1" http://example/a ...).
 */

package com.ebremer.beakgraph.rdfarray.results;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import com.ebremer.beakgraph.rdfarray.SeqText;
import java.io.OutputStream;
import java.io.Writer;
import java.util.List;
import java.util.Objects;

import org.apache.jena.atlas.io.AWriter;
import org.apache.jena.atlas.io.IO;
import org.apache.jena.atlas.lib.EscapeStr;
import org.apache.jena.graph.Node;
import org.apache.jena.query.ARQ;
import org.apache.jena.riot.out.NodeToLabel;
import org.apache.jena.riot.resultset.ResultSetLang;
import org.apache.jena.riot.rowset.RowSetWriter;
import org.apache.jena.riot.rowset.RowSetWriterFactory;
import org.apache.jena.riot.system.SyntaxLabels;
import org.apache.jena.sparql.core.Var;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.exec.RowSet;
import org.apache.jena.sparql.resultset.ResultSetException;
import org.apache.jena.sparql.util.Context;

public class RowSetWriterCSV implements RowSetWriter {

    public static RowSetWriterFactory factory = lang -> {
        if ( !Objects.equals(lang, ResultSetLang.RS_CSV) )
            throw new ResultSetException("RowSetWriter for CSV asked for a " + lang);
        return new RowSetWriterCSV();
    };

    static final String NL          = "\r\n";
    static final String headerBytes = "_askResult" + NL;
    static final String yesString   = "true";
    static final String noString    = "false";

    private RowSetWriterCSV() {}

    @Override
    public void write(OutputStream out, RowSet resultSet, Context context) {
        output(IO.wrapUTF8(out), resultSet, context);
    }

    @Override
    public void write(Writer out, RowSet resultSet, Context context) {
        output(IO.wrap(out), resultSet, context);
    }

    @Override
    public void write(OutputStream out, boolean result, Context context) {
        output(IO.wrapUTF8(out), result);
    }

    private static void output(AWriter out, boolean booleanResult) {
        try {
            out.write(headerBytes);
            if ( booleanResult )
                out.write(yesString);
            else
                out.write(noString);
            out.write(NL);
        } finally {
            out.flush();
        }
    }

    private static void output(AWriter out, RowSet rowSet, Context context) {
        try {
            boolean outputGraphBNodeLabels = (context != null) && context.isTrue(ARQ.outputGraphBNodeLabels);
            NodeToLabel bnodes = outputGraphBNodeLabels
                    ? SyntaxLabels.createNodeToLabelAsGiven()
                    : SyntaxLabels.createNodeToLabel();

            String sep = null;
            List<Var> vars = rowSet.getResultVars();

            // Convert to Vars and output the header line.
            for ( Var var : vars ) {
                String v = var.getVarName();
                if ( sep != null )
                    out.write(sep);
                else
                    sep = ",";
                out.write(csvSafe(v));
            }
            out.write(NL);

            // Data output
            for ( ; rowSet.hasNext() ; ) {
                sep = null;
                Binding b = rowSet.next();

                for ( Var v : vars ) {
                    if ( sep != null )
                        out.write(sep);
                    sep = ",";

                    Node n = b.get(v);
                    if ( n != null )
                        output(out, n, bnodes);
                }
                out.write(NL);
            }
        } finally { out.flush(); }
    }

    private static void output(AWriter w, Node n, NodeToLabel bnodes) {
        String str;
        // Without quotes.
        if ( n.isLiteral() )
            str = n.getLiteralLexicalForm();
        else if ( n.isURI() )
            str = n.getURI();
        else if ( n.isBlank() ) {
            str = bnodes.get(null, n);
            // Comes with leading "_:"
        } else if ( n.isTripleTerm() ) {
            str = SeqText.string(n) ;
        } else if ( SeqTerms.isSeq(n) ) {
            StringBuilder sb = new StringBuilder();
            appendSeq(sb, n, bnodes);
            str = sb.toString();
        } else {
            str = "?";
        }
        str = csvSafe(str);
        w.write(str);
        w.flush();
    }

    /**
     * rdf-array: a sequence is one cell, {@code ("1" http://a.example/o (…))}, quoted once as any
     * cell is (rdf-array.md, "SPARQL results"; rdf-tests-contrib {@code results/sequences.csv}).
     * Elements are separated by one space, with no space inside the parentheses. A literal is its
     * lexical form in double quotes, with {@code \} and {@code "} escaped as Turtle escapes them; like
     * a literal cell, it loses its datatype and language. An IRI is bare, a blank node is
     * {@code _:label}, a triple term is written as in a cell, and an inner sequence is written the
     * same way. The spec gives no CSV spelling for an empty slot, so it is written {@code undef},
     * as in Turtle.
     */
    private static void appendSeq(StringBuilder sb, Node seq, NodeToLabel bnodes) {
        sb.append('(');
        boolean first = true;
        for ( Node e : SeqTerms.elements(seq) ) {
            if ( !first )
                sb.append(' ');
            first = false;
            if ( SeqTerms.isUndef(e) )
                sb.append("undef");
            else if ( SeqTerms.isSeq(e) )
                appendSeq(sb, e, bnodes);
            else if ( e.isLiteral() )
                sb.append('"').append(EscapeStr.stringEsc(e.getLiteralLexicalForm())).append('"');
            else if ( e.isURI() )
                sb.append(e.getURI());
            else if ( e.isBlank() )
                sb.append(bnodes.get(null, e));
            else if ( e.isTripleTerm() )
                sb.append(SeqText.string(e));
            else
                sb.append('?');
        }
        sb.append(')');
    }

    static protected String csvSafe(String str) {
        // Apparently, there are CSV parsers that only accept "" as an escaped quote
        // if inside a "..."
        if ( str.contains("\"") || str.contains(",") || str.contains("\r") || str.contains("\n") )
            str = "\"" + str.replaceAll("\"", "\"\"") + "\"";
        else if ( str.isEmpty() )
            // Return the quoted empty string.
            str = "\"\"";
        return str;
    }
}
