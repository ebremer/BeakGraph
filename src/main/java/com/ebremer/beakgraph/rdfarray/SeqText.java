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
 * Changed for BeakGraph (STOCKJENA.md §2.6): adapted from Apache Jena's rdf-array branch, the sequences of
 * org.apache.jena.sparql.util.FmtUtils.stringForNode and NodeFactoryExtra.parseNode.
 */

package com.ebremer.beakgraph.rdfarray;

import com.ebremer.beakgraph.core.lib.SeqTerms;
import java.util.ArrayList;
import java.util.List;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.graph.Triple;
import org.apache.jena.riot.RiotException;
import org.apache.jena.riot.system.PrefixMap;
import org.apache.jena.riot.system.Prefixes;
import org.apache.jena.riot.tokens.Token;
import org.apache.jena.riot.tokens.TokenType;
import org.apache.jena.riot.tokens.Tokenizer;
import org.apache.jena.riot.tokens.TokenizerText;
import org.apache.jena.sparql.ARQConstants;
import org.apache.jena.sparql.serializer.SerializationContext;
import org.apache.jena.sparql.sse.SSE;
import org.apache.jena.sparql.util.FmtUtils;

/** A term, RDF-array sequences included, to text and back, as the tabular results formats need it. */
public final class SeqText {

    private SeqText() {}

    /** {@link FmtUtils#stringForNode(Node)}, with sequences. */
    public static String string(Node n) {
        return string(n, new SerializationContext(ARQConstants.getGlobalPrefixMap()));
    }

    /** {@link FmtUtils#stringForNode(Node, SerializationContext)}, with sequences. */
    public static String string(Node n, SerializationContext context) {
        StringBuilder sb = new StringBuilder();
        append(sb, n, context);
        return sb.toString();
    }

    private static void append(StringBuilder sb, Node n, SerializationContext context) {
        if (SeqTerms.isSeq(n)) {
            boolean any = false;
            for (Node e : SeqTerms.elements(n)) {
                sb.append(any ? " " : "( ");
                any = true;
                append(sb, e, context);
            }
            sb.append(any ? " )" : "()");
        } else if (SeqTerms.isUndef(n)) {
            sb.append("undef");
        } else if (SeqTerms.holdsSequence(n)) {
            Triple t = n.getTriple();
            sb.append("<<( ");
            append(sb, t.getSubject(), context);
            sb.append(" ");
            append(sb, t.getPredicate(), context);
            sb.append(" ");
            append(sb, t.getObject(), context);
            sb.append(" )>>");
        } else {
            FmtUtils.stringForNode(sb, n, context);
        }
    }

    /** {@code NodeFactoryExtra.parseNode}, with sequences: one term, and white space around it. */
    public static Node parse(String text) {
        Tokenizer tokenizer = TokenizerText.create().fromString(text).build();
        Node node = parse(text, tokenizer, Prefixes.adapt(SSE.getPrefixMapRead()));
        if (tokenizer.hasNext()) {
            throw new RiotException("Trailing characters in string: " + text);
        }
        return node;
    }

    private static Node parse(String text, Tokenizer tokenizer, PrefixMap prefixes) {
        if (!tokenizer.hasNext()) {
            throw new RiotException("Empty RDF term");
        }
        Node node = term(text, tokenizer, tokenizer.next(), prefixes);
        if (node.isURI() && node.getURI().indexOf(' ') >= 0) {
            throw new RiotException("Space(s) in  IRI: " + text);
        }
        return node;
    }

    private static Node term(String text, Tokenizer tokenizer, Token token, PrefixMap prefixes) {
        if (token.hasType(TokenType.L_TRIPLE)) {
            Node s = parse(text, tokenizer, prefixes);
            Node p = parse(text, tokenizer, prefixes);
            Node o = parse(text, tokenizer, prefixes);
            if (!tokenizer.next().hasType(TokenType.R_TRIPLE)) {
                throw new RiotException("Bad triple term: " + text);
            }
            return NodeFactory.createTripleTerm(s, p, o);
        }
        if (token.hasType(TokenType.LPAREN)) {
            List<Node> elements = new ArrayList<>();
            while (true) {
                if (!tokenizer.hasNext()) {
                    throw new RiotException("Unclosed sequence: " + text);
                }
                Token t = tokenizer.next();
                if (t.hasType(TokenType.RPAREN)) {
                    return SeqTerms.create(elements);
                }
                boolean slot = t.hasType(TokenType.KEYWORD) && "undef".equalsIgnoreCase(t.getImage());
                elements.add(slot ? SeqTerms.UNDEF : term(text, tokenizer, t, prefixes));
            }
        }
        Node node = token.asNode(prefixes);
        if (node == null) {
            throw new RiotException("Bad RDF Term: " + text);
        }
        return node;
    }
}
