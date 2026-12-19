# rdf-array on stock Jena: a plan

- Written: 2026-12-18, on `master` at `1cb82d2`. rdf-array is off by default there, and BeakGraph builds on the
  Jena fork (`6.3.0-array-SNAPSHOT`, the `rdf-array` branch of `ebremer/jena`; TWOJENAS.md, RDFARRY.md §3.1).
- Goal: build BeakGraph on **stock Jena from Maven Central**, and carry rdf-array inside BeakGraph. BeakGraph
  registers its own pieces through Jena's extension points, and the switch is whether they are registered.
- Status: done, and merged into `master` (2026-12-18), which builds on stock Jena 6.3.0 (§4).
  Step 10, proposing hooks to Jena, is optional and open. `master` moved to Jena 6.4.0 the same day, the first upgrade
  without the fork: four copied parsers took Jena's own patch, and one line of a test changed. A spike against stock Jena 6.3.0 (`tools/stockjena-spike`, results in Appendix A) shows what
  stock Jena does with a sequence term, and which of its failures BeakGraph can fix from outside.

**Why.**

- **`master` needs an unpublished fork to build.** Nobody without a local install of the fork can build it.
- **Every Jena upgrade is a re-port.** The fork changes 102 hand-written files of Jena (+2,756 / −565 lines)
  and regenerates the SPARQL parsers. The first port met 62 conflicting files (RDFARRY.md §3.1).
- **The fork has side effects on Jena itself.** With rdf-array on, Jena's manifest-driven conformance
  suites find almost no tests (the fork's `doc/rdf-array.md`, "Status"). About 4,900 tests do not run.
- **The switch could be narrower.** Today it is JVM-wide (`RDFArray`). Functions and property functions can
  be registered in one dataset's context.

**Precedent.** BeakGraph-rs answers rdf-array this way on engines it does not modify (`spargebra`,
`spareval`). It has its own Turtle parser (`rdf/turtle.rs`, 1,552 lines), a rewrite of SPARQL-array into
standard SPARQL (`sparql/array.rs`, 1,687), the sequence functions (`sparql/seq.rs`, 994) and its own results
writers (`sparql/results.rs`, 739). It passes the rdf-array suite's 197 SPARQL tests.

---

## 0. Summary

| # | Decision | Section |
|---|---|---|
| S1 | **The term** is BeakGraph's own: `SeqNode` and `UndefNode` on stock `Node_Ext`. `Node_Ext` already compares by value; `isConcrete()` is overridden. `SeqTerms` owns them. | §2.1 |
| S2 | **Turtle, TriG, N-Triples, N-Quads**: BeakGraph's own readers, adapted from stock's with the fork's sequence rule, registered for those languages with `RDFParserRegistry` when rdf-array is on. | §2.2 |
| S3 | **SPARQL-array is rewritten into stock SPARQL** (ARQ syntax) before the stock parser reads it, as BeakGraph-rs does. Sequence patterns become a property function, `UNNEST` a `LATERAL` group with a property function, and the sequence functions, indexes and slices become `bg:` functions. | §2.3 |
| S4 | **Matching** is the `bg:match` property function: BeakGraph's id-level `SequenceMatcher` over a store, and a term-level matcher elsewhere. | §2.4 |
| S5 | **Order**: `ORDER BY` through BeakGraph's `OpExecutor` (`OpOrder`, `OpTopN`), and `MIN` and `MAX` in the same order. `<`, `<=`, `>` and `>=` between sequences stay the error they are in stock Jena and on the fork. | §2.5 |
| S6 | **Output**: BeakGraph's results writers (JSON, XML, CSV, TSV), registered with `RowSetWriterRegistry`. Its RDF writers are Jena's, given a formatter that spells a sequence (N-Triples, N-Quads, Turtle and TriG). | §2.6 |
| S7 | **CONSTRUCT and DESCRIBE** are answered by BeakGraph over the Graph API. Stock CONSTRUCT drops the term, and stock DESCRIBE goes through the Model API, which refuses it. | §2.7 |
| S8 | **The switch is registration.** On: BeakGraph's readers, functions, property functions and writers are registered. Off: stock's. `InitBeakGraph` applies it at Jena's start-up, as it applies the default today. | §2.8 |
| S9 | **Stores do not change.** v6, v7 and v8 are written byte for byte as now: BeakGraph owns its term order already (`FrozenNodeCmp`, the sequence order of RDFARRY.md §3.3). | — |

**Size.** About 8,800 lines in BeakGraph, about 6,400 of them adapted from Jena or ported from BeakGraph-rs
(§4). They replace a fork of 497 files.

**What stays a limitation** without a change to Jena: the Model API refuses the term, stock isomorphism
does not look inside it, and a query over a dataset that is not BeakGraph's orders and compares sequences
as stock Jena does (§3). Each of these needs a small, general hook in Jena. None needs rdf-array in Jena.

---

## 1. What stock Jena does with a sequence term

The spike defines the term on stock `Node_Ext` and runs it through stock Jena 6.3.0
(Appendix A has every check).

**Works as it is.**

- In-memory graphs: `contains` and `find` with an equal sequence, nested or not.
- SPARQL: sequence terms in results; `=` and `sameTerm`; `DISTINCT` and `GROUP BY`.
- Functions and property functions from stock registries: `SEQ(…)`, `SEQLEN` and `UNNEST` (as a property
  function, also inside `LATERAL`); a sequence pattern with a variable, a gap or a slot.
- Jena's optimizer with those: a `FILTER` after the pattern, `!BOUND` of a variable at a slot, and an
  `OPTIONAL` that binds it later all answer correctly.

**Fails, and BeakGraph can fix it from outside** (the spike's part 2 shows the first three fixed):

| Stock Jena | Fix | Hook |
|---|---|---|
| `ORDER BY` over sequences throws `ARQInternalErrorException` (`NodeCmp.compareRDFTerms`) | sort with BeakGraph's comparator | an `OpExecutor` in the dataset's context (`QC.setFactory`), for `OpOrder` and `OpTopN` |
| `MIN` and `MAX` over sequences fail the query, as `ORDER BY` does | the same comparator | an aggregate of BeakGraph's in place of Jena's, when `OpGroup` runs |
| `<` on sequences is an error, so the `FILTER` drops every row | none: the fork does the same (§2.5) | a subclass of `E_LessThan` would do it, as the spike shows |
| N-Triples, Turtle (pretty and blocks) writers throw `Unknown node type` | spell the sequence | a `NodeFormatterNT` / `NodeFormatterTTL` subclass (`format` is not final); `StreamRDFWriter.register`, `RDFWriterRegistry.register` |
| JSON results write `"o": { }`, XML leaves the value out, CSV writes `?`, TSV throws | write `seq` and `undef` as rdf-array's results table says | `RowSetWriterRegistry.register`. The per-value methods are private, so the four writers are adapted copies |
| CONSTRUCT drops every triple holding a sequence (`TemplateLib`, `NodeUtils.isValidAsRDF`) | fill the template in BeakGraph | the endpoint's CONSTRUCT path (`BGSparqlService`) |
| DESCRIBE throws `Node type not compatible with Model` | describe over the Graph API | the endpoint's DESCRIBE path; Jena's describe registry is global only (`DescribeHandlerRegistry.get(Context)` ignores its argument) |
| Turtle's list rule, `LangTurtleBase.triplesList`, is `protected final` | — | the readers are adapted copies, registered with `RDFParserRegistry` (the spike shows a registered factory is used) |

**Fails, no hook** (§3): the Model API (`StatementImpl.createObject` throws for any `Node_Ext`), and
`IsoMatcher`, which does not map a blank node inside the term.

---

## 2. Design

### 2.1 The term (S1)

- `SeqNode extends Node_Ext<List<Node>>`, over the list it is given (no copy), so that a reader's lazy row
  (RDFARRY.md §3.6) is the term itself, as `createSeqNodeView` is now. `isConcrete()` is true when every
  element is. `toString` spells it as Turtle does.
- `UndefNode extends Node_Ext<…>`, one instance. A slot needs a node of its own so a `List<Node>` can hold it.
- `Node_Ext.equals` and `hashCode` are the list's. A list of nodes compares by value, which is what
  rdf-array's value semantics ask (RDFARRY.md D2) and what in-memory graphs need.
- `SeqTerms` keeps its methods (`isSeq`, `elements`, `create`, `view`, `UNDEF`, `isUndef`, `walk`) on the new
  classes. BeakGraph called the fork's API directly 88 times in 26 files (`isNodeSeq`, `getSeq`,
  `isNodeUndef`, `Node.UNDEF`; the plan first said 95), and `OpUnnest` in one more. Step 1 (done) routed all of them through
  `SeqTerms` while still on the fork, the tests' uses too, with `SeqTerms.gap` for `Node_SeqGap` and
  `SeqTerms.unnestExprs` for `OpUnnest`. Against stock Jena only `SeqTerms` and `InitBeakGraph` fail to
  compile. `InitBeakGraph` sets the fork's switch itself: Jena's start-up runs it, and `SeqTerms` starts
  Jena as it initializes, so going through `SeqTerms` could deadlock two threads. Step 2 (done) gave the
  switch a home of its own, `RdfArraySwitch`, which depends on nothing and reads `jena.rdfarray` itself (off
  when it is not set), so `SeqTerms` no longer starts Jena and `InitBeakGraph` no longer sets a default.
- Step 2 (done) made the terms: `SeqNode`, `UndefNode` and `GapNode` (the fork's `Node_SeqGap`, already a
  `Node_Ext`), package-private beside `SeqTerms`. They keep the fork's semantics exactly, hash constants
  included (24 and 23); `SeqTermsTest` pins them.

### 2.2 Parsers (S2)

- Step 3 (done) put them in `com.ebremer.beakgraph.rdfarray.lang`, under stock's class names so that a
  `diff` against a new Jena release shows BeakGraph's changes alone: `LangTurtleBase`, `LangTurtle`,
  `LangTriG`, `LangNTuple`, `LangNTriples` and `LangNQuads`. Only `LangTurtleBase` (the list rule) and
  `LangNTuple` differ from stock 6.3.0 beyond the package line, and by the fork's changes: a collection is
  one sequence, `()` the empty one, `undef` a slot, and `( … )` is a term in N-Triples and N-Quads. They are
  copies because stock's methods are `final`. Stock's `TokenizerText` is used as it is.
- `RdfArrayReaders` registers them for `Lang.TURTLE`, `N3` (stock reads it with the Turtle parser),
  `TRIG`, `NTRIPLES` and `NQUADS` with `RDFParserRegistry` when rdf-array is on, and puts back what they
  replaced when it is turned off, so that a parse is then stock's by construction (no copy of stock's list
  rule is needed, as the fork's switch needed). `SeqTerms.setEnabled` applies it at once, and
  `InitBeakGraph` at Jena's start-up when the system property says on.
- Nothing more is needed for the parser's checks: stock's `ParserProfileStd` checks each element as it makes
  it, and accepts any `Node_Ext` as a subject or an object.
- RDF/XML and JSON-LD are unchanged: their lists are `rdf:first`/`rdf:rest` either way.

### 2.3 SPARQL-array as a rewrite (S3)

The rewrite reads a query with SPARQL-array's grammar and writes stock SPARQL (ARQ syntax, which has
`LATERAL`), as BeakGraph-rs's `sparql/array.rs` does. A query without SPARQL-array is passed on unchanged.

| SPARQL-array | Stock SPARQL, as step 4 (done) writes it; `bg:` is `urn:x-beakgraph:seq:` |
|---|---|
| `?s :p ( 1 ?x ... ?y )` in a pattern | `?s :p _:q . _:q bg:match ( bg:sequence bg:value 1 bg:variable ?x bg:gap bg:variable ?y )` |
| `...?rest` (named gap); a nested `( … )`; `undef`; `<<( s p o )>>` in one | `bg:run ?rest`; `bg:open … bg:close`; `bg:undef`; `bg:triple` and its three terms |
| `UNNEST(e AS ?x AT ?i)` | `BIND(e AS ?_bg_u1) LATERAL { ?_bg_u1 bg:members ( ?x ?i ) }` |
| `SEQ(a, undef)`, `SEQLEN(s)`, `isSEQ(s)` | `bg:make(a, bg:undef)`, `bg:length(s)`, `bg:is(s)` |
| `s[i]`, `s[m...n]`, `s[m...]`, `s[...n]` | `bg:at(s, i)`, `bg:slice(s, m, n)`, with `bg:end` for an end that is not written |
| `x IN ?seq`, `x NOT IN ?seq` | `bg:in(x, ?seq)`, `bg:notin(x, ?seq)` |
| a sequence in a CONSTRUCT template | a variable that the WHERE clause binds with `bg:make(…)`; BeakGraph fills the template (§2.7) |
| `( … )` in `INSERT DATA` | not supported: stores are read-only, and SPARQL Update is not rewritten |

- `SparqlArrayRewriter` reads the query's structure and changes only what is SPARQL-array's. The rest, white
  space and comments included, is copied, so Jena's messages keep their line numbers, and a query without
  SPARQL-array reaches Jena's parser as it was written. `ParserSparqlArray` is registered for ARQ's syntax and
  SPARQL 1.2's, around the parser it replaces.
- A collection beside a registered property function is a list of arguments, as in stock Jena. So a rewritten
  query, printed and read again, is the same query.
- A query the rewriter cannot read goes to Jena's parser. If Jena reads it and it holds a collection, it is
  refused: read as a list, it would find nothing and say nothing.
- Checked against Jena's parser on the 3,107 queries of the vendored suites and Jena's own: every query Jena
  reads, the rewriter reads, and it finds every collection (`SparqlArrayRewriterTest`).
- `SELECT *` does not show the variables a rewrite adds.
- The words that tag each element tell a variable from a constant. Jena puts values in variables' places in
  `LATERAL` and `GRAPH ?g`, and a bound variable still meets an empty slot, where a constant does not.
- The `bg:` functions are registered with `FunctionRegistry`, the two property functions with
  `PropertyFunctionRegistry`. Both registries can be put in a dataset's context instead of the global one.
- **Filter placement through `UNNEST`** (the fork's `b5122497e3`, 42 s → 0.07 s on the demo store) comes from
  Jena's own optimizer: `SeqAlgebra.prepare` makes `LATERAL { ?u bg:members (…) }` a property function over the
  rows before it, and Jena places filters through those.
- Not chosen: a copy of the fork's `main.jj`, registered for a `Syntax` with `SPARQLParserRegistry`. It gives
  exact error positions, but it puts a 3,000-line grammar and JavaCC back into the build, which is most of
  what this plan removes.

### 2.4 Matching (S4)

- **On a BeakGraph store the pattern goes back where it was written.** Jena plans `bg:match` as a property
  function, so that its optimizer sees the pattern's variables. `SeqAlgebra.fold` then puts the pattern, a
  sequence with variables and gaps, in its triple again, and makes one graph pattern of the neighbours. From
  there everything is as on the fork: `SequenceMatcher` on ids, the element index, the arrays of v8, the
  reorder, parallel scans, `GROUP BY` on ids.
- What cannot be folded stays a property function and matches on terms (`SequencePatterns`, from the fork's
  `SolverRX3`): the end of a property path, a sequence as a subject, a dataset that is not a BeakGraph's. Inside
  `LATERAL` a pattern is folded as each row runs. The same matcher is the reference that
  `SequenceMatcherParityTest` checks the id-level one against, as the fork's solver was.
- **Empty slots and the optimizer.** Jena takes a property function's variables to be always bound, and a slot
  leaves one unbound. `SeqAlgebra.prepare` therefore turns filter placement off for a query in which another
  part may still bind such a variable, and equality substitution off when a filter reads one. A store without
  slots, and a query without such a variable, keep both.
- Jena's `MINUS` and the `GRAPH ?g` walk look at a plan's variables as they run, and Jena does not see those
  inside a sequence: `SeqAlgebra.exposed` shows them.

### 2.5 Order and comparison (S5)

- Step 5 (done): `OpExecutorBG` sorts `OpOrder` and `OpTopN` with `SeqOrder`, which is stock's comparison for
  every other pair of terms and the fork's for sequences: after all other terms, element by element, a slot
  before every term, a proper prefix first. Elements compare by their syntax, as on the fork, so `( 1 10 )`
  comes before `( 1 2 )`. (A store's own order, RDFARRY.md §3.3, compares them by value; a query does not see it.)
- `MIN` and `MAX` use the same order, on ids (`GroupOnIds`) and in Jena's own grouping. The plan had missed
  them: the fork's change to `NodeCmp` covered them without a word, and on stock the whole query failed.
- **`<`, `<=`, `>` and `>=` between sequences stay an error,** and a `FILTER` with one drops its row. The plan was
  to evaluate them. The fork does not, nor does BeakGraph-rs, and rdf-array does not define them.
- `=` and `!=` need nothing: the term compares by value.
- **A long sequence is not read to say how long it is.** Jena keeps the values it makes in a cache, by their
  hash, and a sequence's hash reads every element, which a store decodes as they are read. The fork keeps
  sequences out of that cache. `SeqFunctions` and `SeqOrder` wrap a sequence without it, and the `BIND` of an
  `UNNEST(?seq AS …)` goes once the query is planned.

### 2.6 Output (S6)

- **Results**: adapted copies of stock's writers for JSON, XML, CSV, TSV and text, and of its readers for JSON,
  XML and TSV (`rdfarray/results`, with the fork's spellings of a sequence and of `undef`). The readers are for
  `SERVICE`, for tests, and for a program that reads results. All are registered for their languages when
  rdf-array is on (`RdfArrayWriters`), so Fuseki's content negotiation picks them up.
- **RDF** (`SeqRdfWriters`): Jena's own writer classes, not copies. `SeqFormatter` wraps any of Jena's node
  formatters and spells a sequence around what that formatter writes, for N-Triples, N-Quads, Turtle and TriG.
- **Pretty Turtle and TriG without a copy of `TurtleShell`.** Its constructor takes a formatter, so it writes
  sequences once it is given `SeqFormatter`. Two things cannot be changed from outside: it abbreviates an
  `rdf:first`/`rdf:rest` list to `( … )`, which reads back as a sequence, and it may write a blank node that a
  sequence holds as `[ … ]`, which loses its label. Data with either is written in the block form. The fork
  writes those two cases pretty; what is read back is the same.
- **The endpoint and `-export`** call BeakGraph's writers directly (`RdfArrayWriters.stream` and `write`,
  `SeqFormatter` in `IndexExport`), because a store that holds sequences can be opened with rdf-array off,
  when the registries are stock's. The fork wrote sequences then too.
- **Not covered**: canonical N-Triples and N-Quads (`NTRIPLES_C14N`), which sort by stock's `NodeCmp` (§3), and
  stock's spilling of bindings to disk, which the fork did not read back either. BeakGraph uses neither.

### 2.7 CONSTRUCT and DESCRIBE (S7)

`GraphAnswers` gives both; the endpoint uses it with rdf-array on or off.

- **CONSTRUCT.** Jena's `constructTriples` drops a triple whose object is a sequence, without a word
  (`NodeUtils.isValidAsRDF`). Its `constructQuads` fills the same template and does not ask. `GraphAnswers.construct`
  takes those quads, keeps the default graph's, and asks the question itself, sequences allowed. So Jena still
  runs the query, with its time limit, and fills the template.
- **A sequence in a template** is made by a `BIND` at the end of the WHERE clause (step 4): an unbound variable is
  an empty slot, and a blank node in it is renewed for each solution. With `GROUP BY`, the template sees only the
  groups' keys, so the grouping moves into a sub-SELECT of those keys and the `BIND` goes after it.
- **DESCRIBE** is the description Jena's `DescribeBNodeClosure` gives, over graphs instead of models. The endpoint
  runs the query as the SELECT that finds what to describe. Blank nodes inside a sequence are not followed, as on
  the fork and in BeakGraph-rs. It also describes a resource in a graph named by a blank node, where Jena's
  handler fails (TODO.md, BG-456). While rdf-array is on, the same description is Jena's handler
  (`DescribeHandlerRegistry`), for a program that calls `execDescribe` itself.

### 2.8 The switch (S8)

- **On**, BeakGraph's pieces are registered: readers (`RdfArrayReaders`), query parsers, functions, property
  functions and the DESCRIBE handler (`SparqlArray`), writers and results readers (`RdfArrayWriters`). `InitBeakGraph`
  does it in Jena's start-up, `SeqTerms.setEnabled` at any time after. **Off**, the factories they replaced are put
  back, the same objects and in the same order (`OffIsStockTest`). One exception: Jena does not give back the factory
  of a stream writer, so eight formats get one that makes the same writer of Jena's.
- **Off is stock Jena.** A probe that uses only Jena's API ran in three JVMs: Jena without BeakGraph, BeakGraph with
  rdf-array off, and BeakGraph after on and off. 3,755 RDF files of Jena's and BeakGraph's tests parsed, each written
  in 13 formats and queried, 9,585 query readings with their plans, results written and read back, and the registries
  listed: the same, but for two files on which Jena without BeakGraph differs from run to run too.
- A build with rdf-array off refuses a sequence term and stamps v6, as before.
- A store's own function registry (`BGDatasetGraph`) has the sequence functions only while the switch is on, for a
  dataset that was already open too.
- The switch stays JVM-wide, since Jena's registries of readers and writers are.
- **Start-up.** A class that registers itself must not start Jena from its own static fields: Jena's start-up calls it
  back before it has them, and it registers a null. And `JenaSystem.init()` returns at once while another thread is
  still starting Jena, so `InitBeakGraph.ensureStarted` waits for the end of it, with no lock held. `FirstTouchTest`
  makes each entry point the first thing a fresh JVM touches, 40 ways, some raced against a second thread. A program
  that starts Jena from two threads at once through Jena's own classes can still deadlock, with or without BeakGraph:
  `Var`'s initializer waits for Jena's start-up, which waits for `Var` (TDB's optimizer). Call `JenaSystem.init()`
  first.

---

## 3. What cannot be fixed from outside

| Limitation | Consequence | A hook in Jena that would remove it |
|---|---|---|
| `StatementImpl.createObject` throws for a `Node_Ext` | Model-API code over data with sequences fails: `Model.listStatements()`, `getProperty`, Jena's DESCRIBE handler. While rdf-array is on this reaches every Turtle or TriG file with a collection that the JVM reads into a `Model`, BeakGraph's or not, since the readers are global: step 3 met it in the test suites' own manifests. BeakGraph's main code puts no sequence in a `Model` (VoID counts only IRIs as classes; the server's metadata has no lists) and avoids it for graph answers (§2.7); a program that embeds BeakGraph may not | accept a `Node_Ext` as a resource (the fork's `335ff4d986` does this for its term) |
| `IsoMatcher` does not look inside a `Node_Ext`, and `BNodeIso` takes no two for equal | graphs with blank nodes inside sequences do not compare isomorphic, and `ResultsCompare` in order finds results with sequences different | test-only: BeakGraph's tests use `SeqIso` (step 3), which hands stock's `IsoMatcher` each sequence as nested triple terms |
| `NodeCmp.compareRDFTerms` throws on an unknown node kind | a query over a dataset that is not BeakGraph's (an in-memory one) cannot order sequences | a fallback comparator for `Node_Ext` |
| `NodeUtils.isValidAsRDF` refuses a `Node_Ext` | a program's own `execConstruct` drops the triple, without a word, over any dataset. `GraphAnswers.construct` does not, and the endpoint uses it (§2.7) | accept a concrete `Node_Ext` |
| `FmtUtils` logs "Failed to turn a node into a string" | log noise when a query fails over a sequence | none needed |
| Third-party Jena code (SHACL, Fuseki's other services) | does not know the term | — |

**Upstream.** Six small hooks would remove most of the copies and all of the limitations:

- a fallback comparator for `Node_Ext` in `NodeCmp`;
- `Node_Ext` in the node formatters and the results writers, through a registered formatter;
- `Node_Ext` in the Model API;
- a concrete `Node_Ext` accepted by `isValidAsRDF`;
- `LangTurtleBase.triplesList` not final, or a hook for lists;
- `DescribeHandlerRegistry.get(Context)` honouring its context.

None of them is rdf-array; each is a general extension point. They are worth proposing to Apache Jena once
the copies show what is needed, and the plan does not depend on them.

---

## 4. The plan, step by step

| Step | What | Size | Needs | Delivers |
|---|---|---|---|---|
| 1 | **Done 2026-12-18.** All sequence access through `SeqTerms` (88 calls in 26 files, `OpUnnest` in `ResultCache`; the tests' in 15 more), on the fork | S | — | no change in behaviour. Against stock 6.3.0 the main code fails to compile only in `SeqTerms` and `InitBeakGraph`, and the tests compile: the swap touches those two classes |
| 2 | **Done 2026-12-18, branch `stockjena`.** Stock Jena 6.3.0 in `pom.xml`; `SeqNode`/`UndefNode`/`GapNode`; the switch's state in BeakGraph (§2.1); the reader's lazy view, the writers' ingest, `NodeComparator` and `-verify` on them | M | 1 | stores the fork wrote read the same on stock Jena: the 2026-12-18 corpus built by the fork with rdf-array on, four ways (plain, `-arrays`, `-arrays-only`, `-seqindex`; 2,264 stores each, 60 of them v8), gives the same quads in the same order (74,103, 586 of them with a sequence object; 74,114 and 597 with `-arrays-only`), every sequence is found again from a copy of it but in the 6 stores (3 with `-arrays-only`) where BG-465 stops the lookup on both builds, and `-verify -deep` gives the same verdicts. The writers cannot be compared yet: every engine reads its input through a Jena parser, and a parser of sequences is step 3 |
| 3 | **Done 2026-12-18, branch `stockjena`.** The readers (§2.2), registered when on; `SeqTerms.setEnabled` and `InitBeakGraph` register them (part of step 8) | M | 2 | stores byte for byte as the fork's. rdf-array on: the 2026-12-18 corpus four ways (plain, `-arrays`, `-arrays-only`, `-seqindex`), 2,264 stores each; its rdf-array files and Jena's Turtle tests on all six engines, four ways each, 1,632 stores. Off: 2,194 stores. No store differs, none is missing on either side, and the files refused are refused with the same errors |
| 4 | **Done 2026-12-18, branch `stockjena`.** The rewrite (§2.3), the `bg:` functions, `bg:members`, `bg:match` (§2.4), folded back into the graph pattern on a store | L | 2 | SPARQL-array over stores. 119 queries, the contrib suite's and others on empty slots, joins and filters, over 45 stores (plain, `-seqindex`, `-arrays-only`): 5,355 answers, the fork's but in 17 queries. One needs step 5. In the other 16 the fork is wrong (TODO.md BG-466): the 12 with a filter were checked against the query's unfiltered rows. The contrib suite's own count waits for step 6, which reads its expected results |
| 5 | **Done 2026-12-18, branch `stockjena`.** Order (§2.5): `ORDER BY`, top N, `MIN` and `MAX` | S | 4 | sequences in order as on the fork: 19 queries added to step 4's comparison, rows in their order, over 46 stores, agree on every one; in all 6,348 answers, and only the 16 queries the fork has wrong differ |
| 6 | **Done 2026-12-18, branch `stockjena`.** Output (§2.6): results writers and readers, RDF writers, `-export` | M | 2 | byte for byte as the fork's. **Exports**: 2,264 stores of the corpus, plain and `-arrays-only`, as NT and NQ (index export and generic writer), TTL and TRIG: 27,168 files, none differs. **Results**: the SELECT queries of step 5's comparison over its 46 stores, as JSON, XML, CSV, TSV and text, and JSON, XML and TSV read back: 51,750 outputs; only the 16 queries the fork has wrong (BG-466) differ. **RDF**: 7 of those stores and the corpus in 12 of Jena's formats, 27,252 outputs; 219 differ, all pretty forms of 73 stores with a list or with a blank node inside a sequence, and each reads back as the same data |
| 7 | **Done 2026-12-18, branch `stockjena`.** CONSTRUCT and DESCRIBE (§2.7) | S | 4, 6 | the endpoint's graph answers. Every SELECT query of step 5's comparison made into a CONSTRUCT and a DESCRIBE, and 18 more, over its 46 stores: 18,814 answers, a DESCRIBE's triples in their order; only those of the 16 queries the fork has wrong (BG-466) differ |
| 8 | **Done 2026-12-18, branch `stockjena`.** The switch as registration (§2.8) | S | 3-7 | off is stock Jena: 76,591 lines of a probe's output the same as without BeakGraph, but where Jena varies by itself |
| 9 | **Done 2026-12-18, merged into `master`.** Conformance and parity (§5); docs (SPECIFICATIONS.md, RDFARRY.md, INSTRUCTIONS.md, CHANGELOG.md) | M | 8 | `master`'s Jena comes from Maven Central. Falcon does not yet, as before (README.md) |
| 10 | Optional: propose the hooks of §3 to Apache Jena | S each | 9 | fewer copies |

The branch is red from step 2 until step 4 delivers; steps 5-7 can go in any order after it. After step 2
the main test run has 491 of 3,249 tests failing, and every one needs a later step: input with `( … )` or
`undef` (step 3), SPARQL-array (step 4), sequences in query results and exports (step 6), CONSTRUCT
(step 7). The `rdfarray-off` run passes except for its two tests that turn rdf-array on and parse
sequences (step 3): the W3C RDF 1.2 and SPARQL 1.2 suites pass on stock Jena with rdf-array off.

After step 8 the `rdfarray-off` run passes, 623 tests. The main run, 3,435, was run twice, and each time one Zarr test
failed, a different one, at a rename that Windows refuses now and then (TODO.md BG-467). Each passed in the other run,
and step 7's code has the same failure as often. It is fixed since (a retry), and both runs pass.

After step 7 both runs passed: 3,431 tests in the main run and 619 in `rdfarray-off`.

After step 6 the main run had 12 of 3,420 tests failing, and all 12 waited for step 7 (CONSTRUCT). The
`rdfarray-off` run passed, 611 tests. The contrib suite's SELECT and ASK tests pass; they compare results
through `SeqIso.results`, because stock's comparison in order takes no two sequences for equal (§3).

After step 5 the main run had 81 of 3,405 tests failing: 69 waited for step 6 and 12 for step 7. The
`rdfarray-off` run passed.

After step 4 the main run had 91 of 3,397 tests failing: 10 wait for step 5 (`ORDER BY`), 69 for step 6
(expected results and exports that hold sequences) and 12 for step 7 (CONSTRUCT). The `rdfarray-off` run
passes, 600 tests.

After step 3 the main run had 549 of 3,381 tests failing; there are more of both because classes that could
not build their store now run. By the step that blocks them first: 383 wait for step 4 (SPARQL-array syntax, a
plain `( … )` in a query, the fork's solver as a reference), 2 for step 5, and 164 for step 6 (155 of them
contrib tests that write the parsed document as N-Quads before building from it). The W3C RDF 1.2 and SPARQL
1.2 suites and the SPARQL-CDT suite pass with rdf-array on as well. The `rdfarray-off` run has one failure in
600, the SPARQL-array query of the test that turns rdf-array on.

Found on the way, in `master` as much as here: a nested sequence that does not come from the store cannot
always be looked up (`Recursive update`; TODO.md BG-465), and `-verify -deep` reports three sound stores of
the corpus as failed because of it.

**Lines, roughly.** Readers 1,500 (adapted). Rewrite 1,700 (ported from BeakGraph-rs). Functions,
property functions and the term-level matcher 700. Results writers 1,200 (adapted); with the readers,
3,600 (step 6). RDF writers 700, with no copy of `TurtleShell`. Order, comparison, CONSTRUCT and
DESCRIBE 600. In all about 8,800, of which about 6,400 are adapted or ported.

---

## 5. Tests and acceptance

- **Stores, byte for byte as the fork's build**, rdf-array on and off. Inputs: the corpus of 2026-12-18 (3,236
  Turtle, TriG, N-Triples and N-Quads files from the W3C, rdf-array and Jena suites), the rdf-array
  fixtures, and the writer parity tests on all six engines, `-arrays`, `-arrays-only` and `-seqindex` included.
- **SPARQL-array**: the rdf-array contrib suite over stores (340 of 349 today, 9 aborted with the reason);
  `UndefSlotsStoreTest`, `SequenceQueriesStoreTest` and `ArraySyntaxExamplesStoreTest`; BeakGraph-rs's
  `testdata/sparql-array` answers.
- **The endpoint**: every results format and graph format compared with the fork build's bytes
  (`SPARQLEndPointSequenceResultsTest` and the CONSTRUCT and DESCRIBE tests).
- **W3C RDF 1.2 and SPARQL 1.2 suites** in both modes, as the `rdfarray-off` execution runs them now.
- **Jena's own suites are untouched**: BeakGraph no longer changes Jena.
- **Speed**: the `UNNEST` demo query of RDFARRY.md (50 portraits, 0.07 s with the fork) and the sequence
  matching benchmark (`SequenceMatchingBenchmarkTest`), within the fork build's times.

**Result (2026-12-18, the final code).**

- **Stores**: 12,882 compared, none differs: the corpus with rdf-array on (plain, `-arrays`, `-arrays-only`,
  `-seqindex`; 2,264 stores each) and off (2,194), and its array files on six engines, four ways each (1,632).
- **Tests**: 3,437 and 623 (`rdfarray-off`), none failing. CI's seven other runs (methods 1, 3 and 4, packed arrays,
  the element index, v8, the term-level solver) pass too. BeakGraph-rs's 197 SPARQL-array tests are the contrib
  suite's own files, which pass here.
- **Answers and output**: steps 6 and 7 (§4), repeated on step 8's code: only the 16 queries of BG-466 differ.
- **Speed**, medians of three rounds on a quiet machine, fork → here: `UNNEST` of 2 million members 1.06 → 1.03 s;
  scans and filters of 400,000 sequences 18 to 79 → 20 to 39 ms; `GROUP BY` 54 → 40 ms; results in JSON, XML, CSV and
  TSV within 5%. **Not within the fork's times**, which §5 asks: an exact lookup 0.12 → 0.26 ms, the sum of all
  400,000 `SEQLEN`s 4.7 → 8.5 ms, a join 3.9 → 5.2 ms, an index or slice of long sequences 0.9 → 1.2 ms, and the N-Triples export
  0.79 → 0.92 s.

---

## 6. Risks and open questions

- **The rewrite is not a grammar.** It must tokenize SPARQL faithfully (strings, IRIs, comments, `...` beside
  a decimal), and its error positions are its own. BeakGraph-rs's rewrite and its tests are the model.
- **Printing a query (settled in step 4).** Stock prints `rdf:first`/`rdf:rest` triples as `( … )`, and leaves
  out the variable that names the list; the fork's printer did not. BeakGraph never reads back a query it
  printed, so nothing in it changes meaning, but a program that does, with rdf-array on, gets a sequence. The
  result cache kept answers by the printed query, and two queries may print alike: its key holds the algebra
  too. The two tests that pin the fork's printing are disabled with that reason.
- **Speed (measured after step 4).** Twelve queries over 400,000 three-element sequences and 50 of 60 × 60,
  medians of three rounds beside the fork build: scans, filters and `UNNEST` of everything within 9% of it,
  `GROUP BY` and a join from `VALUES` faster. Planning a sequence pattern adds about 0.1 ms to a query, which
  only a lookup shows (0.10 ms → 0.20 ms); two `UNNEST`s with a filter on both positions take 1.4 to 2.1 ms
  where the fork takes 0.9 to 1.1. After step 5, on 20 sequences of 100,000 elements: `SEQLEN`, an index, a
  slice, `ORDER BY` and `MAX` in 0.5 to 1.7 ms on both builds, and `UNNEST` of all two million members 1.2 s on
  both.
- **`LATERAL` and property functions instead of `OpUnnest`.** Speed must be measured (§5). The filter
  placement the fork added for `UNNEST` moves into the rewrite.
- **The copies drift.** Adapted parsers and writers must be re-synced with each Jena release, though that is
  far less than re-porting the fork. The hooks of §3 would shrink them.
- **Global registries.** Readers and writers replace stock's for the whole JVM while rdf-array is on, as the
  switch does now.
- **A program that embeds BeakGraph** and uses Jena's Model API over sequences loses what the fork gives it
  (§3).
- **rdf-array is still moving** (`rdf-undef` is a strawman). Either way the change lands in one place; here
  that place is BeakGraph.
- **BeakGraph-rs** is not affected: stores do not change. The two implementations end up with one
  architecture: a reader, a rewrite, functions and writers of their own over an engine they do not modify.

---

## Appendix A: the spike

`tools/stockjena-spike` (`pom.xml`, `Spike.java`): stock `jena-arq` 6.3.0 from Maven Central, nothing from
the fork on the class path. Run with `mvn -q dependency:build-classpath -Dmdep.outputFile=cp.txt` and then
`java -cp "$(cat cp.txt)" Spike.java`. Results on 2026-12-18:

| Check | Stock Jena 6.3.0 |
|---|---|
| graph `contains` an equal sequence; `find` an equal nested sequence | OK |
| `SELECT`: sequence terms come back | OK |
| `FILTER(?o = bg:seq(1,2,3))`; `sameTerm` with a slot | OK |
| `bg:seqlen` (SEQLEN) | OK |
| `?o bg:members (?x ?i)` (UNNEST), a slot leaving `?x` unbound; inside `LATERAL` | OK |
| `?o bg:match (1 ?x 3)` with a slot; `(1 bg:gap)` | OK |
| pattern then `FILTER(?x > 1)`; then `FILTER(!BOUND(?x))`; then `OPTIONAL { BIND(9 AS ?x) }` | OK |
| `DISTINCT ?o`, `GROUP BY ?o` over sequences | OK |
| `ORDER BY ?o` | throws `ARQInternalErrorException: Compare: …` |
| `FILTER(?o < bg:seq(2))` | no rows (the comparison is an error) |
| `CONSTRUCT { ?s :q ?o }` | 1 of 4 triples: the three with a sequence are dropped |
| `DESCRIBE :a` | throws `JenaException: Node type not compatible with Model` |
| JSON results | `"o": { }` |
| XML results | the value left out, a warning logged |
| CSV results | `?` |
| TSV results | throws `Unknown node type` |
| N-Triples, Turtle pretty, Turtle blocks writers | throw `Unknown node type` |
| Model API `listStatements` | throws `Node type not compatible with Model` |
| `IsoMatcher`, blank node inside a sequence | not isomorphic |
| `RDFParserRegistry.registerLangTriples(Lang.TURTLE, …)` | OK: the registered factory is used |
| `LangTurtleBase.triplesList` | `final`: the reader must be copied |
| **Part 2, fixed from outside:** `ORDER BY ?o` through an `OpExecutor` in the dataset's context | OK, in rdf-array's order |
| `ORDER BY DESC(?o) LIMIT 2` (`OpTopN`) through it | OK |
| `<` through an `E_LessThan` subclass put in by an algebra transform | OK |
| N-Triples through a `NodeFormatterNT` subclass | OK: `<…c> <…p> ( ( "1"^^<…integer> ) _:Bb1 ) .` |

---

## Appendix B: where each piece of the fork goes

| In the fork | With stock Jena | In BeakGraph |
|---|---|---|
| `Node_Seq`, `Node_Undef`, `NodeFactory.createSeqNode(View)`, `Node.isNodeSeq` (jena-core) | `Node_Ext` | `SeqNode`, `UndefNode`, `SeqTerms` |
| Turtle, TriG, N-Triples, N-Quads (`LangTurtleBase`, `LangNTuple`, `ParserProfile`, `Checker`) | `RDFParserRegistry` | adapted readers |
| The SPARQL grammar (`main.jj`, regenerated `ARQParser`, `SPARQLParser12`) | the stock parser | the rewrite |
| `ElementUnnest`, `OpUnnest`, `QueryIterUnnest`, filter placement through `UNNEST` | `LATERAL`, `PropertyFunctionRegistry` | `bg:members`; placement in the rewrite |
| `E_MkSeq`, `E_SeqLen`, `E_IsSeq`, `E_SeqAt`, `E_SeqSlice*`, `E_InSeq`, `SeqFunctions` | `FunctionRegistry` | `bg:` functions |
| `Node_SeqGap` | an IRI in the property function's arguments | `bg:gap`, `bg:gapVar` |
| `SolverRX3`, `SolverRX4` (sequence patterns) | `PropertyFunctionRegistry` | `bg:match`: `SequenceMatcher` on ids, a term-level matcher elsewhere |
| `OpVars`, `VarFinder` (a slot leaves a variable unbound) | — (stock already handles property functions) | BeakGraph's planner, as now |
| `NodeCmp`, `NodeValue` (order; sequences not cached) | `QC.setFactory` | `SeqOrder`, in `OpExecutorBG` and `GroupOnIds`; `SeqFunctions.value` |
| `NodeUtils.isValidAsRDF`, `TemplateLib` (CONSTRUCT) | `constructQuads`, which does not ask | `GraphAnswers` |
| `RowSetWriterJSON`, `XML`, `CSV`, `TSV` and the readers | `RowSetWriterRegistry`, `RowSetReaderRegistry` | adapted writers and readers (`rdfarray/results`) |
| `NodeFormatterBase`, `NodeFmtLib` | `StreamRDFWriter.register`, `RDFWriterRegistry.register` | `SeqFormatter`, around any of Jena's formatters |
| `TurtleShell` (blank nodes inside a sequence; lists) | `RDFWriterRegistry.register` | `SeqRdfWriters`: stock's `TurtleShell`, or the block form for those two |
| `StatementImpl` (Model API) | — | not available (§3) |
| `IsoAlg`, `GraphMatcher` | — | a test helper, `SeqIso` (step 3) |
| `G`, `GraphList` (lists as sequences) | — | `ManifestLists` (tests) reads manifests with stock's Turtle parser, whatever the switch says (step 3) |
| `RDFArray` (the switch) | — | `RdfArraySwitch` (step 2); registration in `InitBeakGraph` (step 8) |
