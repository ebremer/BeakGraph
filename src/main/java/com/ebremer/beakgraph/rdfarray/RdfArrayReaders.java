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
 * Changed for BeakGraph (STOCKJENA.md §2.2): the reader around a parser is adapted from Apache Jena
 * 6.3.0's org.apache.jena.riot.lang.RiotParsers (AbstractReaderRIOTLang), over BeakGraph's parsers.
 */

package com.ebremer.beakgraph.rdfarray;

import com.ebremer.beakgraph.rdfarray.lang.LangNQuads;
import com.ebremer.beakgraph.rdfarray.lang.LangNTriples;
import com.ebremer.beakgraph.rdfarray.lang.LangTriG;
import com.ebremer.beakgraph.rdfarray.lang.LangTurtle;
import java.io.InputStream;
import java.io.Reader;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.jena.atlas.web.ContentType;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFParserRegistry;
import org.apache.jena.riot.ReaderRIOT;
import org.apache.jena.riot.ReaderRIOTFactory;
import org.apache.jena.riot.system.ParserProfile;
import org.apache.jena.riot.system.StreamRDF;
import org.apache.jena.riot.tokens.Tokenizer;
import org.apache.jena.riot.tokens.TokenizerText;
import org.apache.jena.sparql.util.Context;

/**
 * BeakGraph's readers of RDF-array sequences for Turtle, N3, TriG, N-Triples
 * and N-Quads (STOCKJENA.md §2.2). While rdf-array is on they are Jena's
 * readers for those languages, registered with {@link RDFParserRegistry}; when
 * it is turned off, the factories they replaced are put back, so a parse is
 * stock Jena's by construction. {@link com.ebremer.beakgraph.core.lib.SeqTerms#setEnabled(boolean)}
 * and Jena's start-up ({@link com.ebremer.beakgraph.core.lib.InitBeakGraph})
 * apply the switch here.
 *
 * <p>A collection {@code ( ... )} is then one sequence term, {@code ()} the
 * empty one and {@code undef} an empty slot, and N-Triples and N-Quads read a
 * sequence as a term, as the Jena fork's readers did with rdf-array on.
 * RDF/XML and JSON-LD are not affected: their lists stay
 * {@code rdf:first}/{@code rdf:rest} lists either way.
 */
public final class RdfArrayReaders {

    /** Turtle and N3 (stock Jena reads N3 with its Turtle parser too). */
    public static final ReaderRIOTFactory factoryTTL =
            (lang, profile) -> new ReaderLang(Lang.TURTLE, profile, LangTurtle::new);
    public static final ReaderRIOTFactory factoryTRIG =
            (lang, profile) -> new ReaderLang(Lang.TRIG, profile, LangTriG::new);
    public static final ReaderRIOTFactory factoryNT =
            (lang, profile) -> new ReaderLang(Lang.NTRIPLES, profile, LangNTriples::new);
    public static final ReaderRIOTFactory factoryNQ =
            (lang, profile) -> new ReaderLang(Lang.NQUADS, profile, LangNQuads::new);

    /** What each language's reader was before BeakGraph's replaced it: put back when rdf-array is turned off. */
    private static final Map<Lang, ReaderRIOTFactory> replaced = new LinkedHashMap<>();

    private RdfArrayReaders() {}

    /** Registers BeakGraph's readers ({@code on}), or puts back the ones they replaced. */
    public static synchronized void apply(boolean on) {
        if (on) {
            register(Lang.NTRIPLES, factoryNT, false);
            register(Lang.N3, factoryTTL, false);
            register(Lang.TURTLE, factoryTTL, false);
            register(Lang.NQUADS, factoryNQ, true);
            register(Lang.TRIG, factoryTRIG, true);
        } else {
            for (Map.Entry<Lang, ReaderRIOTFactory> e : replaced.entrySet()) {
                Lang lang = e.getKey();
                if (isOurs(RDFParserRegistry.getFactory(lang))) {
                    if (RDFParserRegistry.isQuads(lang)) {
                        RDFParserRegistry.registerLangQuads(lang, e.getValue());
                    } else {
                        RDFParserRegistry.registerLangTriples(lang, e.getValue());
                    }
                }
            }
            replaced.clear();
        }
    }

    /** Whether BeakGraph's reader is the one registered for {@code lang}. */
    public static boolean registered(Lang lang) {
        return isOurs(RDFParserRegistry.getFactory(lang));
    }

    private static boolean isOurs(ReaderRIOTFactory f) {
        return f == factoryTTL || f == factoryTRIG || f == factoryNT || f == factoryNQ;
    }

    private static void register(Lang lang, ReaderRIOTFactory ours, boolean quads) {
        ReaderRIOTFactory current = RDFParserRegistry.getFactory(lang);
        if (current == ours) {
            return;
        }
        if (!isOurs(current)) {
            replaced.put(lang, current);
        }
        if (quads) {
            RDFParserRegistry.registerLangQuads(lang, ours);
        } else {
            RDFParserRegistry.registerLangTriples(lang, ours);
        }
    }

    /** A parser of one of BeakGraph's languages, made over a tokenizer. */
    @FunctionalInterface
    private interface LangMaker {
        org.apache.jena.riot.lang.LangRIOT make(Tokenizer tokens, ParserProfile profile, StreamRDF dest, Context context);
    }

    /** Stock Jena's {@code RiotParsers.AbstractReaderRIOTLang}, over BeakGraph's parsers. */
    private static final class ReaderLang implements ReaderRIOT {
        private final Lang lang;
        private final ParserProfile parserProfile;
        private final LangMaker maker;

        ReaderLang(Lang lang, ParserProfile parserProfile, LangMaker maker) {
            this.lang = lang;
            this.parserProfile = parserProfile;
            this.maker = maker;
        }

        @Override
        public void read(InputStream input, String baseURI, ContentType ct, StreamRDF output, Context context) {
            Tokenizer tokenizer = TokenizerText.create().source(input).errorHandler(parserProfile.getErrorHandler()).build();
            read(tokenizer, output, context);
        }

        private void checkParserProfile(ParserProfile parserProfile, String baseURI) {
            if (Lang.NTRIPLES.equals(lang) || Lang.NQUADS.equals(lang)) {
                // N-Triples and N-Quads have no relative IRIs.
            } else {
                String parserProfileBase = parserProfile.getBaseURI();
                if (parserProfileBase == null && baseURI != null) {
                    parserProfile.setBaseIRI(baseURI);
                }
            }
        }

        @Override
        public void read(Reader reader, String baseURI, ContentType ct, StreamRDF output, Context context) {
            checkParserProfile(parserProfile, baseURI);
            Tokenizer tokenizer = TokenizerText.create().source(reader).errorHandler(parserProfile.getErrorHandler()).build();
            read(tokenizer, output, context);
        }

        private void read(Tokenizer tokenizer, StreamRDF output, Context context) {
            maker.make(tokenizer, parserProfile, output, context).parse();
        }
    }
}
