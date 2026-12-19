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
 * Changed for BeakGraph (STOCKJENA.md §2.6): the spelling of a sequence is that of Jena's rdf-array branch
 * (org.apache.jena.riot.out.NodeFormatterBase).
 */

package com.ebremer.beakgraph.rdfarray;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import org.apache.jena.atlas.io.AWriter;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.Triple;
import org.apache.jena.riot.out.NodeFormatter;

/**
 * Any of Jena's node formatters, taught RDF-array sequences (STOCKJENA.md §2.6): {@code ( e1 e2 )},
 * {@code ()} for the empty one and {@code undef} for an empty slot, with every other term, and every element,
 * spelled by the formatter it is given.
 */
public final class SeqFormatter implements NodeFormatter {

    private final NodeFormatter terms;

    public SeqFormatter(NodeFormatter terms) {
        this.terms = terms;
    }

    @Override
    public void format(AWriter w, Node n) {
        format(w, n, terms);
    }

    /** Writes {@code n}: what holds a sequence here, all else with {@code terms}. */
    static void format(AWriter w, Node n, NodeFormatter terms) {
        if (SeqTerms.isSeq(n)) {
            boolean any = false;
            for (Node e : SeqTerms.elements(n)) {
                w.print(any ? " " : "( ");
                any = true;
                format(w, e, terms);
            }
            w.print(any ? " )" : "()");
        } else if (SeqTerms.isUndef(n)) {
            w.print("undef");
        } else if (n.isTripleTerm() && SeqTerms.holdsSequence(n)) {
            Triple t = n.getTriple();
            tripleTerm(w, t.getSubject(), t.getPredicate(), t.getObject(), terms);
        } else {
            terms.format(w, n);
        }
    }

    private static void tripleTerm(AWriter w, Node s, Node p, Node o, NodeFormatter terms) {
        w.print("<<( ");
        format(w, s, terms);
        w.print(" ");
        format(w, p, terms);
        w.print(" ");
        format(w, o, terms);
        w.print(" )>>");
    }

    @Override public void formatTripleTerm(AWriter w, Node n)         { format(w, n, terms); }
    @Override public void formatTripleTerm(AWriter w, Node s, Node p, Node o) { tripleTerm(w, s, p, o, terms); }
    @Override public void formatURI(AWriter w, Node n)                { terms.formatURI(w, n); }
    @Override public void formatURI(AWriter w, String uri)            { terms.formatURI(w, uri); }
    @Override public void formatVar(AWriter w, Node n)                { terms.formatVar(w, n); }
    @Override public void formatVar(AWriter w, String name)           { terms.formatVar(w, name); }
    @Override public void formatBNode(AWriter w, Node n)              { terms.formatBNode(w, n); }
    @Override public void formatBNode(AWriter w, String label)        { terms.formatBNode(w, label); }
    @Override public void formatLiteral(AWriter w, Node n)            { terms.formatLiteral(w, n); }
    @Override public void formatLitString(AWriter w, String lex)      { terms.formatLitString(w, lex); }
    @Override public void formatLitLang(AWriter w, String lex, String lang) { terms.formatLitLang(w, lex, lang); }
    @Override public void formatLitLangDir(AWriter w, String lex, String lang, String dir) { terms.formatLitLangDir(w, lex, lang, dir); }
    @Override public void formatLitDT(AWriter w, String lex, String datatype) { terms.formatLitDT(w, lex, datatype); }
}
