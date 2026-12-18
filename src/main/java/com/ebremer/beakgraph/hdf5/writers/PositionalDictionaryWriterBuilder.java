package com.ebremer.beakgraph.hdf5.writers;

import java.util.Map;
import com.ebremer.beakgraph.core.Futures;
import java.util.Collections;
import com.ebremer.beakgraph.Params;
import com.ebremer.beakgraph.core.fuseki.BGVoIDSD;
import com.ebremer.beakgraph.core.lib.CdtTerms;
import com.ebremer.beakgraph.core.lib.CompoundTerms;
import com.ebremer.beakgraph.core.lib.SeqTerms;
import com.ebremer.beakgraph.core.lib.Stats;
import com.ebremer.beakgraph.core.lib.TripleTerms;
import com.ebremer.beakgraph.utils.RdfSources;
import com.ebremer.beakgraph.huge.SpatialAugmenter;
import com.ebremer.halcyon.hilbert.WKTDatatype;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.graph.Triple;
import com.ebremer.beakgraph.core.lib.RelativeIris;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.riot.system.AsyncParserBuilder;
import org.apache.jena.sparql.core.Quad;
import org.apache.jena.vocabulary.RDF;
import org.apache.jena.vocabulary.XSD;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import static com.ebremer.beakgraph.Params.BGVOID;
import com.ebremer.ns.GEO;

/**
 * Ingest stage of the in-memory writers: parses the sources into the quad
 * array, the per-section node sets and the statistics the dictionary and
 * index stages read. Internal writer API, not a stable public surface: the
 * ultra engine subclasses it and the parallel engine reuses its parse. The
 * node-set getters are read-only views; {@link #getQuads()} is the live array
 * the index stage reorders in place. A builder is single-use - {@link #build()}
 * a second time is refused rather than accumulating a second parse into the
 * first one's sets (BG-274, BG-102).
 */
public class PositionalDictionaryWriterBuilder {
    static {
        // Deterministic datatype registration before any document is parsed.
        com.ebremer.halcyon.hilbert.WKTDatatype.register();
    }

    private static final Logger logger = LoggerFactory.getLogger(PositionalDictionaryWriterBuilder.class);
    private File src;
    private File dest;
    /** When non-empty, ALL of these documents are parsed into ONE store (-merge); src is ignored. */
    private final List<File> sources = new ArrayList<>();
    /** Replacement-label counter for AlignBnodes; never resets, so labels stay unique across merged sources. */
    private final long[] bnodeCounter = {0};
    private final HashSet<Node> entities = new HashSet<>();   // URIs & BNodes from G, S, O
    private final HashSet<Node> predicates = new HashSet<>(); // URIs from P
    private final HashSet<Node> literals = new HashSet<>();   // Literals from O
    private final HashSet<Node> uniqueGraphs = new HashSet<>();
    private final HashSet<Node> uniqueSubjects = new HashSet<>();
    private final HashSet<Node> uniqueObjects = new HashSet<>();

    private final HashSet<String> dataTypes = new HashSet<>();
    private final Stats stats = new Stats();
    private long numQuads;
    private String name;
    private final ArrayList<Quad> quadslist = new ArrayList<>();
    private Quad[] quads = null;
    private final HashMap<Node,Node> bmap = new HashMap<>();
    private boolean spatial = false;
    private boolean features = false;
    private int MaxX = Integer.MIN_VALUE;
    private int MaxY = Integer.MIN_VALUE;
    // Sentinel base: relative references in the source are parsed against this
    // stable, reserved (.invalid) host that survives IRI normalization, then
    // stripped back to relative form for storage (RelativeIris) and resolved
    // at query time against the URL the .h5 file is served from. Protected:
    // the ultra subclass parses documents itself and must use the identical
    // base. One constant for every engine, so they cannot drift apart.
    protected static final String REL_BASE = RelativeIris.SENTINEL_BASE;
    
    /**
     * Spatial index entry parameters. Each geometry part's bbox is covered by
     * whole Hilbert cells at the coarsest scale where the cover holds at most
     * {@link #MAX_INDEX_CELLS} cells, stored as hal:hilbertCell{scale} values.
     * The query side covers ITS bbox with ranges at every scale using the same
     * floor snapping (see SpatialIndexIterator), so any bbox overlap shares a
     * cell at the stored scale: candidates have no false negatives, and the
     * sfIntersects filter - which the rewrite no longer removes from the plan -
     * eliminates the false positives with real JTS geometry.
     */
    public static final String HILBERT_CELL_NS = "https://halcyon.is/ns/hilbertCell";
    public static final int MAX_INDEX_CELLS = 16;
    public static final int MAX_INDEX_SCALE = 30;


    // Null when voidMode == NONE (the default): no statistics are collected
    // and no urn:x-beakgraph:void graph is written.
    private BGVoIDSD xvoid;
    private com.ebremer.beakgraph.core.VoidMode voidMode = com.ebremer.beakgraph.core.VoidMode.NONE;

    private SequenceArrays.Options arrays;

    /** {@code -arrays} (format v7, RDFARRY.md §3.5): the native arrays, or null for none. */
    public PositionalDictionaryWriterBuilder setArrays(SequenceArrays.Options options) {
        this.arrays = options;
        return this;
    }

    public SequenceArrays.Options getArrays() { return arrays; }

    /** {@code -arrays-only}: the sequences stored only as arrays (empty without it, or when none packs). */
    private Set<Node> packedOnly = Set.of();

    /**
     * The top-level sequences {@code -arrays-only} stores only in {@code /.BG/arrays} (RDFARRY.md step 9):
     * those a tensor or ragged class takes and no sequence stored with its elements holds. Empty without
     * {@code -arrays-only}, or when none packs; then the store is v7.
     */
    public Set<Node> getPackedOnly() { return packedOnly; }

    /** {@code -arrays-only}: the packed sequences that hold a leaf or inner sequence that keeps its row. */
    private Set<Node> sharingPacked = Set.of();

    /**
     * The sequences of {@link #getPackedOnly} with a leaf or an inner sequence, at any depth, that also has a
     * dictionary row because something else uses it: a reader must look such a leaf up to join on it.
     */
    public Set<Node> getSharingPacked() { return sharingPacked; }

    /** {@code -arrays-only}: the quads' objects that pack but keep their elements. */
    private Set<Node> heldBack = Set.of();

    /**
     * The objects of quads that pack as numbers but that a sequence stored with its elements also holds: they
     * keep their elements, and no class takes them, so that in a v8 store every row of a tensor or ragged
     * class is held only there. Empty without {@code -arrays-only}.
     */
    public Set<Node> getHeldBack() { return heldBack; }

    private boolean sequenceIndex;

    /** {@code -seqindex} (format v7, RDFARRY.md step 8): the element index of the sequences. */
    public PositionalDictionaryWriterBuilder setSequenceIndex(boolean on) {
        this.sequenceIndex = on;
        return this;
    }

    public boolean getSequenceIndex() { return sequenceIndex; }

    /** VoID statistics mode (NONE default, EXACT = -void, SKETCH = -voidsketch). */
    public PositionalDictionaryWriterBuilder setVoidMode(com.ebremer.beakgraph.core.VoidMode mode) {
        this.voidMode = mode;
        return this;
    }

    private String voidDatasetIri = Params.VOID_DATASET_IRI;

    /** IRI of the sd:Dataset resource the statistics graph describes (BG-109). */
    public PositionalDictionaryWriterBuilder setVoidDatasetIri(String iri) {
        this.voidDatasetIri = iri;
        return this;
    }

    public String getVoidDatasetIri() { return voidDatasetIri; }
    
    public File getDestination() { return dest; }

    // The configuration, readable by the subclasses that drive their own
    // parse (the ultra ingest used to keep shadow copies of it, BG-313).
    protected final File getSource() { return src; }
    protected final List<File> getSources() { return Collections.unmodifiableList(sources); }
    protected final boolean isSpatial() { return spatial; }
    protected final boolean isFeatures() { return features; }
    protected final com.ebremer.beakgraph.core.VoidMode getVoidMode() { return voidMode; }

    /**
     * The LIVE quad array (never a copy): the index stage sorts it in place,
     * and the in-memory engines hold exactly one copy of the quads by design.
     */
    public Quad[] getQuads() { return quads; }

    // Read-only views: consumers (the dictionary writers, the columnar list
    // fills, the ultra index) only read them (BG-274).
    public Set<Node> getEntities() { return Collections.unmodifiableSet(entities); }
    public Set<Node> getPredicates() { return Collections.unmodifiableSet(predicates); }
    public Set<Node> getLiterals() { return Collections.unmodifiableSet(literals); }
    public Set<Node> getUniqueGraphs() { return Collections.unmodifiableSet(uniqueGraphs); }
    public Set<Node> getUniqueSubjects() { return Collections.unmodifiableSet(uniqueSubjects); }
    public Set<Node> getUniqueObjects() { return Collections.unmodifiableSet(uniqueObjects); }
    
    public PositionalDictionaryWriterBuilder setSource(File src) {
        this.src = src; return this;
    }

    /**
     * Merge mode: parse every given document into the one store being built.
     * Blank nodes stay distinct per document; everything else (dictionaries,
     * VoID statistics, indexes) is computed over the union.
     */
    public PositionalDictionaryWriterBuilder setSources(List<File> files) {
        this.sources.clear();
        this.sources.addAll(files);
        return this;
    }

    private File sourceRoot;

    /** Merge mode: root the documents' stored relative references are taken from (see {@link RelativeIris#parseBase}). */
    public PositionalDictionaryWriterBuilder setSourceRoot(File root) {
        this.sourceRoot = root;
        return this;
    }

    /** The base {@code input} is parsed against: the sentinel, or its per-document merge base. */
    protected String parseBase(File input) {
        List<File> inputs = sources.isEmpty() ? List.of(src) : sources;
        return RelativeIris.parseBase(input, inputs, sourceRoot);
    }

    public PositionalDictionaryWriterBuilder setSpatial(boolean flag) {
        this.spatial = flag; return this;
    }
    
    public PositionalDictionaryWriterBuilder setFeatures(boolean flag) {
        this.features = flag; return this;
    }
    
    public PositionalDictionaryWriterBuilder setDestination(File dest) {
        this.dest = dest; return this;
    }
    
    public long getNumberOfQuads() { return numQuads; }
    public Stats getStats() { return stats; }
    public String getName() { return name; }
    public Set<String> getDataTypes() { return Collections.unmodifiableSet(dataTypes); }
    
    public PositionalDictionaryWriterBuilder setName(String name) {
        this.name = name; return this;
    }
    
    /**
     * Spatial index + derived-feature quads for one geometry-carrying quad.
     * ONE implementation for every engine: {@link SpatialAugmenter}, the
     * disk pipeline's port of the ~150-line block that lived here, is now the
     * only copy - the two had to stay byte-identical to each other and to
     * SpatialIndexIterator's floor snapping (BG-296). Protected, thread-safe:
     * the ultra subclass's per-document parallel parse calls it too.
     */
    protected ArrayList<Quad> addSpatial(Quad quad) {
        return new SpatialAugmenter(features).addSpatial(quad);
    }


    /**
     * Blank-node alignment, THE implementation for the sequential parse and
     * the ultra per-document parse (BG-313): every blank node - in the graph,
     * subject or object position, or inside a triple term, which shares the
     * quad's document scope so a label keeps co-referring inside and outside
     * the term - is replaced by its scoped alias {@code <labelPrefix><counter>}
     * in first-encounter order. Not synchronized: one parse drives one map.
     */
    protected static Quad alignBnodes(Quad quad, Map<Node, Node> bmap, long[] counter, String labelPrefix) {
        Node g = quad.getGraph();
        Node s = quad.getSubject();
        Node o = quad.getObject();
        boolean oCompound = CompoundTerms.isCompound(o);
        if (!(g.isBlank() || s.isBlank() || o.isBlank() || oCompound)) {
            return quad;
        }
        java.util.function.UnaryOperator<Node> align = n -> n.isBlank()
                ? bmap.computeIfAbsent(n, k -> NodeFactory.createBlankNode(Params.blankNodeLabel(labelPrefix, counter[0]++)))
                : n;
        Node g2 = align.apply(g);
        Node s2 = align.apply(s);
        // A blank node inside a triple term or a sequence shares the quad's
        // document scope, at any depth, in first-encounter order.
        Node o2 = oCompound ? CompoundTerms.map(o, align) : align.apply(o);
        if (g2 == g && s2 == s && o2 == o) {
            return quad;
        }
        return new Quad(g2, s2, quad.getPredicate(), o2);
    }

    /**
     * The per-quad normalization chain both parses apply, in this order:
     * default-graph sentinel, relativize, blank-node alignment, numeric
     * canonicalization (BG-313).
     */
    protected final Stream<Quad> normalizedQuads(Stream<Quad> parsed, Map<Node, Node> bmap, long[] counter,
                                                 String labelPrefix) {
        return parsed
                .map(quad -> quad.isDefaultGraph()
                        ? new Quad(Quad.defaultGraphIRI, quad.getSubject(), quad.getPredicate(), quad.getObject())
                        : quad)
                .map(this::relativize)
                .map(quad -> alignBnodes(quad, bmap, counter, labelPrefix))
                .map(this::canonicalizeNumericObject);
    }
    
    /**
     * Restores document-relative IRIs to their relative form for storage.
     * Relative references in the source were resolved against the sentinel base
     * during parsing; here that base is stripped so the empty reference
     * {@code <>} becomes "" and a sibling {@code <x.png>} becomes "x.png". They
     * are resolved against the serving URL at query time.
     */
    protected final Quad relativize(Quad q) {
        return RelativeIris.relativizeQuad(q);   // the one implementation (BG-432)
    }

    /**
     * Numeric literal canonicalization policy: xsd:int / xsd:long / xsd:float /
     * xsd:double objects are stored by VALUE and the reader regenerates the
     * canonical lexical form, so two lexical variants of one value ("01" vs
     * "1"^^xsd:int) would become two term-distinct dictionary entries that both
     * extract to the same canonical term - duplicate "equal" entries that break
     * the strict ordering the dictionary binary search relies on, leaving some
     * triples unreachable by term lookup. Rewriting the object to its canonical
     * term at ingest collapses the variants onto one entry and keeps locate()
     * and extract() symmetric. (The value-typed storage never preserved the
     * non-canonical lexical form anyway.)
     */
    protected final Quad canonicalizeNumericObject(Quad quad) {
        Node o = quad.getObject();
        // Inside a triple term the same duplicate-"equal"-entries hazard applies
        // to the term's OBJECT component (subjects/predicates cannot be
        // literals), and inside a sequence to every element, so the node-level
        // rule recurses through map(): ( "042"^^xsd:int ) is stored as ( 42 ).
        Node canon = CompoundTerms.isCompound(o)
                ? CompoundTerms.map(o, PositionalDictionaryWriterBuilder::canonicalizeNumericNode)
                : canonicalizeNumericNode(o);
        if (canon == o) return quad;
        return new Quad(quad.getGraph(), quad.getSubject(), quad.getPredicate(), canon);
    }

    /**
     * Node-level canonicalization: the canonical value term for a well-formed
     * xsd:int / xsd:long / xsd:float / xsd:double literal, the node itself
     * (same instance) otherwise - including ill-formed numerics, which stay
     * term-exact on the strings path. Public: the disk pipeline's quad-level
     * mirror delegates here instead of keeping a byte-identical copy.
     */
    public static Node canonicalizeNumericNode(Node o) {
        if (!o.isLiteral()) return o;
        String dt = o.getLiteralDatatypeURI();
        try {
            Node canonical = null;
            if (XSD.xint.getURI().equals(dt)) {
                if (o.getLiteralValue() instanceof Number n) canonical = NodeFactory.createLiteralByValue(n.intValue());
            } else if (XSD.xlong.getURI().equals(dt)) {
                if (o.getLiteralValue() instanceof Number n) canonical = NodeFactory.createLiteralByValue(n.longValue());
            } else if (XSD.xfloat.getURI().equals(dt)) {
                if (o.getLiteralValue() instanceof Number n) canonical = NodeFactory.createLiteralByValue(n.floatValue());
            } else if (XSD.xdouble.getURI().equals(dt)) {
                if (o.getLiteralValue() instanceof Number n) canonical = NodeFactory.createLiteralByValue(n.doubleValue());
            }
            if (canonical == null || canonical.equals(o)) return o;
            return canonical;
        } catch (RuntimeException e) {
            // Malformed numeric literal: leave it untouched; downstream handling decides.
            return o;
        }
    }

    /**
     * getLiteralValue(), or null for an ill-typed literal ("abc"^^xsd:int). RDF
     * permits such terms and parsers accept them with a warning; they are counted
     * toward (and stored via) the lexical strings path instead of aborting the
     * whole build on a DatatypeFormatException.
     */
    private static Object literalValueOrNull(Node o) {
        try {
            return o.getLiteralValue();
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static void countStringStored(Stats stats, String lex) {
        stats.longestStringLength = Math.max(stats.longestStringLength, lex.length());
        stats.shortestStringLength = Math.min(stats.shortestStringLength, lex.length());
        stats.numStrings++;
    }

    /**
     * Counts one DISTINCT literal into {@code stats}, choosing the same storage
     * class (long/int/float/double/strings, with the ill-typed and dateTime
     * special cases) that {@link MultiTypeDictionaryWriter} will pick when it
     * encodes the node. Extracted from {@link #ProcessQuad} so the ultra
     * writer's post-dedup, chunk-parallel stats pass counts literals with
     * EXACTLY the sequential rules (a drifted copy here would corrupt buffer
     * allocation, not just reporting). Called once per unique literal here;
     * the disk pipeline calls it once per OCCURRENCE, which is safe because
     * only the min/max values and the zero-ness of the counts are consumed
     * there (BG-297: it used to keep a byte-identical copy).
     */
    public static void countLiteralStats(Node o, Stats stats) {
        String dt = o.getLiteralDatatypeURI();
        if (dt.equals(XSD.xlong.getURI())) {
            if (literalValueOrNull(o) instanceof Number n) {
                stats.maxLong = Math.max(stats.maxLong, n.longValue());
                stats.minLong = Math.min(stats.minLong, n.longValue());
                stats.numLong++;
            } else {
                countStringStored(stats, o.getLiteralLexicalForm()); // ill-typed: strings path
            }
        } else if (dt.equals(XSD.xint.getURI())) {
            // Only xsd:int (32-bit bounded) is bit-packed here. xsd:integer is
            // unbounded, so it is handled by the string fallback below instead;
            // bit-packing it would truncate large values and change the datatype
            // to xsd:int on read-back.
            if (literalValueOrNull(o) instanceof Number n) {
                stats.maxInteger = Math.max(stats.maxInteger, n.intValue());
                stats.minInteger = Math.min(stats.minInteger, n.intValue());
                stats.numInteger++;
            } else {
                countStringStored(stats, o.getLiteralLexicalForm()); // ill-typed: strings path
            }
        } else if (dt.equals(XSD.xfloat.getURI())) {
            if (literalValueOrNull(o) instanceof Number n) {
                stats.maxFloat = Math.max(stats.maxFloat, n.floatValue());
                stats.minFloat = Math.min(stats.minFloat, n.floatValue());
                stats.numFloat++;
            } else {
                countStringStored(stats, o.getLiteralLexicalForm()); // ill-typed: strings path
            }
        } else if (dt.equals(XSD.xdouble.getURI())) {
            if (literalValueOrNull(o) instanceof Number n) {
                stats.maxDouble = Math.max(stats.maxDouble, n.doubleValue());
                stats.minDouble = Math.min(stats.minDouble, n.doubleValue());
                stats.numDouble++;
            } else {
                countStringStored(stats, o.getLiteralLexicalForm()); // ill-typed: strings path
            }
        } else if (dt.equals(XSD.xstring.getURI()) || dt.equals(GEO.wktLiteral.getURI()) || dt.equals(XSD.xboolean.getURI()) || dt.equals(RDF.langString.getURI())) {
            // rdf:langString shares the strings buffer; its language tag is
            // stored separately by MultiTypeDictionaryWriter (langs/langTags).
            countStringStored(stats, o.getLiteralLexicalForm());
        } else if (dt.equals(XSD.dateTime.getURI())) {
            String lex = o.getLiteralLexicalForm();
            int t = lex.indexOf('T');
            countStringStored(stats, (t > 0) ? lex.substring(0, t) : lex);
        } else {
            // Any other datatype (xsd:integer, xsd:decimal, xsd:date, custom
            // datatypes, ...) is stored verbatim in the strings buffer by
            // MultiTypeDictionaryWriter, tagged with its datatype IRI. Count it
            // toward numStrings so that buffer is always allocated; otherwise the
            // writer would have nowhere to put it and would drop the node,
            // desynchronising the offset/datatype buffers and corrupting the dictionary.
            countStringStored(stats, o.getLiteralLexicalForm());
        }
    }

    /**
     * One quad through the ingest guards and registration, as a parse feeds
     * them. Package-private for the guard tests: the parsers refuse most of
     * what the guards refuse (a sequence inside a triple term, undef outside a
     * sequence, nesting past their own bound) before it reaches a build, so
     * the guards are exercised directly, as {@link #requirePredicate} is.
     */
    void processQuadForTest(Quad quad) {
        ProcessQuad(quad);
    }

    private void ProcessQuad(Quad quad) {
        Node g = quad.getGraph();
        Node s = quad.getSubject();
        Node p = quad.getPredicate();
        Node o = quad.getObject();       
        uniqueGraphs.add(g);
        uniqueSubjects.add(s);
        boolean newObject = uniqueObjects.add(o);
        if (!entities.contains(g)) {
            if (g.isBlank()) {
                stats.numBlankNodes++;
            } else if (g.isURI()) {
                stats.numIRI++;
            } else {
                throw new IllegalStateException("Unexpected graph node type (not URI or blank" + SeqTerms.positionNote(g) + "): " + g);
            }
            entities.add(g);
        }
        if (!entities.contains(s)) {
            if (s.isBlank()) {
                stats.numBlankNodes++;
            } else if (s.isURI()) {
                stats.numIRI++;
            } else {
                // Same guard as the graph and object positions: any other node kind
                // (e.g. a triple term) writes no dictionary entry and silently
                // desynchronizes every id after it. Fail the build loudly instead.
                throw new IllegalStateException("Unexpected subject node type (not URI or blank" + SeqTerms.positionNote(s) + "): " + s);
            }
            entities.add(s);
        }
        if (!predicates.contains(p)) {
            requirePredicate(p);
            stats.numIRI++;
            predicates.add(p);
        }
        if (o.isLiteral()) {
            registerLiteral(o);
        } else if (o.isTripleTerm()) {
            registerTripleTerm(o);
        } else if (SeqTerms.isSeq(o)) {
            if (arrays != null && arrays.only()) {
                registerObjectSequence(o, newObject);
            } else {
                registerSequence(o);
            }
        } else {
            if (!entities.contains(o)) {
                if (o.isBlank()) {
                    stats.numBlankNodes++;
                } else if (o.isURI()) {
                    stats.numIRI++;
                } else {
                    throw new IllegalStateException("Unexpected object node type (not URI, blank, literal, triple term "
                            + "or sequence" + SeqTerms.positionNote(o) + "): " + o);
                }
                entities.add(o);
            }
        }
    }

    /**
     * The predicate-position term-kind guard every ingest path applies
     * (this builder, the ultra ingest, the disk pipeline): a predicate must be
     * an IRI (SPECIFICATIONS.md §9.5). Every accepted syntax's parser already
     * refuses a blank-node or literal predicate (Turtle, N-Triples, N-Quads and
     * TriG error out; JSON-LD drops the property), so this is defence in depth
     * for programmatic and future sources - without it a non-IRI predicate
     * reached the predicates dictionary and failed there with "No writer buffer
     * for literal datatype", far from its cause (BG-295).
     */
    public static void requirePredicate(Node p) {
        if (!p.isURI()) {
            throw new IllegalStateException("Unexpected predicate node type (not URI" + SeqTerms.positionNote(p) + "): " + p);
        }
    }

    /**
     * Records one literal OBJECT - top-level or inside a triple term - into the
     * literals dictionary set with its stats accounting. Idempotent per term.
     */
    private void registerLiteral(Node o) {
        if (literals.contains(o)) {
            return;
        }
        // Blank nodes or relative IRIs inside a composite (cdt:) literal would
        // silently stop co-referring with the graph. Reject at ingest (checked
        // once per distinct literal; parses composite values only).
        CdtTerms.requireStorable(o);
        dataTypes.add(o.getLiteralDatatypeURI());
        countLiteralStats(o, stats);
        literals.add(o);
    }

    /** Records an IRI or blank node encountered inside a triple term into the entity dictionary set. */
    private void registerEntity(Node n) {
        if (!entities.contains(n)) {
            if (n.isBlank()) {
                stats.numBlankNodes++;
            } else {
                stats.numIRI++;
            }
            entities.add(n);
        }
    }

    /**
     * Records a triple term and, recursively, every component into the
     * dictionary sets. Interiors get DICTIONARY entries, not role-list
     * membership (CHANGELOG.md "Format v5 design notes"): an IRI appearing only inside a triple
     * term is an entity, but it is not a subject/object for the
     * uniqueSubjects/uniqueObjects role lists. The triple term itself joins the
     * literals section (it is macro-ranked after every literal, so the section
     * stays sorted with triple terms as a contiguous suffix). Component kinds
     * are guarded loudly, matching the top-level position guards.
     */
    private void registerTripleTerm(Node tt) {
        if (literals.contains(tt)) {
            return; // components were registered when the term first appeared
        }
        TripleTerms.walk(tt, new TripleTerms.ComponentVisitor() {
            @Override
            public void component(TripleTerms.Position position, Node n) {
                switch (position) {
                    case SUBJECT -> {
                        if (!(n.isBlank() || n.isURI())) {
                            throw new IllegalStateException(
                                    "Unexpected triple-term subject (not URI or blank): " + n + " in " + tt);
                        }
                        registerEntity(n);
                    }
                    case PREDICATE -> {
                        if (!n.isURI()) {
                            throw new IllegalStateException(
                                    "Unexpected triple-term predicate (not URI): " + n + " in " + tt);
                        }
                        if (!predicates.contains(n)) {
                            stats.numIRI++;
                            predicates.add(n);
                        }
                    }
                    case OBJECT -> {
                        if (n.isLiteral()) {
                            registerLiteral(n);
                        } else if (n.isBlank() || n.isURI()) {
                            registerEntity(n);
                        } else if (SeqTerms.isSeq(n)) {
                            // An open question of rdf-array's (#5), refused as
                            // jena-array refuses it (SPECIFICATIONS.md §9.5).
                            throw new IllegalStateException(
                                    "Unexpected triple-term object: a sequence inside a triple term is not stored: "
                                    + n + " in " + tt);
                        } else {
                            throw new IllegalStateException(
                                    "Unexpected triple-term object node type: " + n + " in " + tt);
                        }
                    }
                }
            }

            @Override
            public void nestedTripleTerm(Node nested) {
                if (!literals.contains(nested)) {
                    stats.numTripleTerms++;
                    literals.add(nested);
                }
            }
        });
        stats.numTripleTerms++;
        literals.add(tt);
    }

    /**
     * Records a sequence and, recursively, every element into the dictionary
     * sets (SPECIFICATIONS.md §7.6b), as {@link #registerTripleTerm} does for a
     * triple term: elements get dictionary entries, not role-list membership,
     * a nested sequence is a term of its own in the literals section (its
     * suffix, macro rank 5), and a slot is nobody's entry. Element kinds are
     * guarded loudly at every depth ({@link SeqTerms#walk}, shared with the
     * ultra ingest).
     */
    private void registerSequence(Node seq) {
        if (literals.contains(seq)) {
            return; // elements were registered when the sequence first appeared
        }
        SeqTerms.walk(seq, new SeqTerms.ElementVisitor() {
            @Override public void literal(Node n) { registerLiteral(n); }
            @Override public void entity(Node n) { registerEntity(n); }
            @Override public void tripleTerm(Node n) { registerTripleTerm(n); }
            @Override public boolean nestedSequence(Node n) {
                if (literals.contains(n)) {
                    return false;
                }
                stats.numSequences++;
                literals.add(n);
                return true;
            }
        });
        stats.numSequences++;
        literals.add(seq);
    }
    
    /** {@code -arrays-only}: the quads' objects that pack as numbers, their insides not walked. */
    private final Set<Node> packCandidates = new HashSet<>();
    /** {@code -arrays-only}: the sequences whose elements were registered, each once. */
    private final Set<Node> walkedSequences = new HashSet<>();
    /** {@code -arrays-only}: the sequences met inside a walked one, which keep their elements. */
    private final Set<Node> nestedSequences = new HashSet<>();

    /**
     * {@code -arrays-only}: registers a quad's object that is a sequence by the rule of {@link #splitPacked},
     * applied as the quads come: one that packs as numbers is a row with its inside closed (its leaves are
     * registered only if something else holds them); any other has its elements registered, at every depth,
     * and a sequence met inside it is walked too, even one that packs as a quad's object elsewhere. So the
     * literals section holds what is kept, counted once, and nothing is registered to be dropped.
     */
    private void registerObjectSequence(Node seq, boolean newObject) {
        if (literals.add(seq)) {
            stats.numSequences++;
        }
        if (!newObject) {
            return;     // decided at its first occurrence as an object
        }
        if (SequenceArrays.packsAsNumbers(seq, arrays.minLeaves())) {
            packCandidates.add(seq);
            return;
        }
        registerElements(seq);
    }

    private void registerElements(Node seq) {
        if (!walkedSequences.add(seq)) {
            return;
        }
        SeqTerms.walk(seq, new SeqTerms.ElementVisitor() {
            @Override public void literal(Node n) { registerLiteral(n); }
            @Override public void entity(Node n) { registerEntity(n); }
            @Override public void tripleTerm(Node n) { registerTripleTerm(n); }
            @Override public boolean nestedSequence(Node n) {
                if (literals.add(n)) {
                    stats.numSequences++;
                }
                nestedSequences.add(n);
                return walkedSequences.add(n);
            }
        });
    }

    private boolean parsed = false;

    public PositionalDictionaryWriter build() throws IOException {
        parse();
        return new PositionalDictionaryWriter(this);
    }

    /**
     * Runs the full ingest pipeline - parse, bnode alignment, numeric
     * canonicalization, spatial/feature augmentation, VoID statistics - leaving
     * the collected quads, node sets, and stats in this builder. Shared verbatim
     * by {@link #build()} and the parallel subclass
     * (com.ebremer.beakgraph.hdf5.writers.parallel), which differ only in which
     * dictionary writer they construct from the collected state.
     */
    protected final void parse() throws IOException {
        final AtomicLong quadcount = new AtomicLong();
        logger.trace("Creating dictionary...");
        if (sources.isEmpty() && src == null) {
            throw new IllegalStateException("No source set: call setSource() or setSources()");
        }
        if (parsed) {
            // The node sets, stats and bnode counter accumulate; a second parse
            // would silently fold two stores' terms into one dictionary (BG-102).
            throw new IllegalStateException("PositionalDictionaryWriterBuilder is single-use: create a new builder per store");
        }
        parsed = true;
        final List<File> inputs = sources.isEmpty() ? List.of(src) : List.copyOf(sources);
        this.xvoid = BGVoIDSD.forMode(voidMode, voidDatasetIri);
        for (File input : inputs) {
            parseSource(input, quadcount);
            // Blank-node labels are document-scoped in RDF: two sources may both
            // say _:b0 and mean different nodes (the parser keeps labels as
            // given). Clearing the alignment map per document keeps them
            // distinct, while the never-reset bnodeCounter keeps the replacement
            // labels unique across the whole (possibly merged) store.
            bmap.clear();
        }
        // VoID/SD metadata accumulated over ALL sources (only when requested)
        if (xvoid != null) {
            Model xxx = xvoid.getModel();
            xxx.listStatements().forEach(s -> {
                Triple ff = s.asTriple();
                Quad qqq = canonicalizeNumericObject(Quad.create(BGVOID, ff));
                ProcessQuad(qqq);
                quadslist.add(qqq);
            });
        }
        // Set sum logic for backward compatibility in Stats object
        stats.numGraphs = entities.size();
        stats.numSubjects = entities.size();
        stats.numPredicates = predicates.size();
        stats.numObjects = entities.size() + literals.size();

        this.numQuads = quadcount.get();
        this.quads = quadslist.toArray(Quad[]::new);
        quadslist.clear();
        if (arrays != null && arrays.only()) {
            splitPackedAtIngest();
        }
        logger.info("Dictionary created. Total quads: {}", this.numQuads);
    }

    /**
     * {@code -arrays-only}: what {@link #splitPacked} works out from the quads, from what the ingest kept
     * as it went ({@link #registerObjectSequence}): the literals section is already what is kept, so only
     * the packed, held-back and sharing sets are left to find.
     */
    private void splitPackedAtIngest() {
        Set<Node> packed = new HashSet<>(packCandidates);
        packed.removeAll(nestedSequences);
        if (!packed.isEmpty()) {
            Set<Node> heldBack = new HashSet<>(packCandidates);
            heldBack.retainAll(nestedSequences);
            Set<Node> sharing = new HashSet<>();
            for (Node seq : packed) {
                if (holdsKept(seq, literals)) {
                    sharing.add(seq);
                }
            }
            this.packedOnly = Collections.unmodifiableSet(packed);
            this.sharingPacked = Collections.unmodifiableSet(sharing);
            this.heldBack = Collections.unmodifiableSet(heldBack);
            logger.info("-arrays-only: {} sequences stored only as arrays, {} keep their elements as a sequence"
                    + " stored with its elements holds them", packed.size(), heldBack.size());
        }
        packCandidates.clear();
        walkedSequences.clear();
        nestedSequences.clear();
    }

    /**
     * {@code -arrays-only}: works out, from the objects and the quads, which top-level sequences are stored
     * only as arrays and which literals-section terms something else still needs; records the first (and
     * those of them {@linkplain #getSharingPacked sharing} a kept term) for the getters. Returns the terms
     * to keep, or null when no sequence is stored only as an array. Every ingest leaves out what this says
     * (the disk engines by the same rule, in their merge), so their sections are the same.
     *
     * <p>A sequence is stored only as an array when it is the object of a quad, packs as numbers, and no
     * sequence stored with its elements holds it. Each of the three is decided where the sequence is met,
     * one occurrence at a time: a quad's object that packs is not walked, any other sequence is, at every
     * depth, and a sequence met inside one walked keeps its elements, whether or not it packs elsewhere.
     */
    protected final Set<Node> splitPacked(Iterable<Node> objects, Quad[] allQuads) {
        Set<Node> candidates = new HashSet<>();
        for (Node o : objects) {
            if (SeqTerms.isSeq(o) && SequenceArrays.packsAsNumbers(o, arrays.minLeaves())) {
                candidates.add(o);
            }
        }
        if (candidates.isEmpty()) {
            return null;
        }
        Set<Node> kept = new HashSet<>();
        Set<Node> walked = new HashSet<>();
        Set<Node> nested = new HashSet<>();
        for (Quad q : allQuads) {
            keep(q.getObject(), candidates, kept, walked, nested);
        }
        Set<Node> packed = new HashSet<>(candidates);
        packed.removeAll(nested);
        if (packed.isEmpty()) {
            return null;
        }
        candidates.retainAll(nested);
        this.heldBack = Collections.unmodifiableSet(candidates);
        Set<Node> sharing = new HashSet<>();
        for (Node seq : packed) {
            if (holdsKept(seq, kept)) {
                sharing.add(seq);
            }
        }
        this.packedOnly = Collections.unmodifiableSet(packed);
        this.sharingPacked = Collections.unmodifiableSet(sharing);
        return kept;
    }

    /** Whether a leaf or inner sequence of {@code seq}, at any depth, is in {@code kept}. */
    private static boolean holdsKept(Node seq, Set<Node> kept) {
        for (Node e : SeqTerms.elements(seq)) {
            if (SeqTerms.isUndef(e)) {
                continue;
            }
            if (kept.contains(e) || (SeqTerms.isSeq(e) && holdsKept(e, kept))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Marks what an object needs in the literals section: a quad's object that packs keeps its row with its
     * inside closed; any other sequence's elements are marked at every depth ({@link #keepElements}).
     */
    private static void keep(Node o, Set<Node> candidates, Set<Node> kept, Set<Node> walked, Set<Node> nested) {
        if (o.isLiteral()) {
            kept.add(o);
        } else if (o.isTripleTerm()) {
            keepTripleTerm(o, kept);
        } else if (SeqTerms.isSeq(o)) {
            kept.add(o);
            if (!candidates.contains(o)) {
                keepElements(o, kept, walked, nested);
            }
        }
    }

    /**
     * Marks the elements of a sequence stored with its elements, once per sequence ({@code walked}): its
     * leaves, triple terms and nested sequences, which are {@code nested} and stored with their elements
     * too, so walked in turn, even one that packs as a quad's object elsewhere.
     */
    private static void keepElements(Node seq, Set<Node> kept, Set<Node> walked, Set<Node> nested) {
        if (!walked.add(seq)) {
            return;
        }
        SeqTerms.walk(seq, new SeqTerms.ElementVisitor() {
            @Override public void literal(Node n) { kept.add(n); }
            @Override public void entity(Node n) { }
            @Override public void tripleTerm(Node n) { keepTripleTerm(n, kept); }
            @Override public boolean nestedSequence(Node n) {
                kept.add(n);
                nested.add(n);
                return walked.add(n);
            }
        });
    }

    private static void keepTripleTerm(Node tt, Set<Node> kept) {
        if (!kept.add(tt)) {
            return;
        }
        TripleTerms.walk(tt, new TripleTerms.ComponentVisitor() {
            @Override
            public void component(TripleTerms.Position position, Node n) {
                if (position == TripleTerms.Position.OBJECT && n.isLiteral()) {
                    kept.add(n);
                }
            }

            @Override
            public void nestedTripleTerm(Node nested) {
                kept.add(nested);
            }
        });
    }

    /** Parses one source document into the shared collected state. */
    private void parseSource(File input, AtomicLong quadcount) throws IOException {
        // The syntax comes from the file name (TriG, N-Quads, N-Triples,
        // RDF/XML, JSON-LD, Turtle; .gz and .zip handled) instead of
        // hardcoding Turtle: this is a quad store, and named graphs can only
        // arrive through a quad-capable syntax.
        // Only OPENING the source is reported as an I/O failure: a parse error
        // or an ingest guard used to be re-wrapped by an outer catch as "I/O
        // error while reading RDF source", burying the real message two causes
        // deep (BG-98).
        RdfSources.OpenedSource opened;
        try {
            opened = RdfSources.open(input);
        } catch (FileNotFoundException e) {
            throw new IOException("Source file not found: " + input, e);
        } catch (IOException e) {
            throw new IOException("I/O error while reading RDF source: " + input, e);
        }
        try (opened) {
            // Parse relative references against a stable sentinel base so they
            // resolve deterministically (not against the process working
            // directory). The relativize() step below strips the sentinel back
            // off; the relative form is resolved at query time against the URL
            // the .h5 file is served from.
            AsyncParserBuilder parserBuilder = RdfSources.parser(opened, parseBase(input), input);
            final List<Future<ArrayList<Quad>>> spatialTasks = new ArrayList<>();
            // A per-task virtual-thread executor (final API since JDK 21). Its
            // try-with-resources close() blocks until every submitted spatial task finishes,
            // giving the same "join all forked work" guarantee as a structured task scope -
            // without depending on a preview API. The quad stream is a resource
            // too, declared after the executor so it closes FIRST: closing it
            // aborts and joins Jena's parser thread when the loop below throws
            // (a guard, an invalid term), which otherwise stayed parked on its
            // full queue for the life of the process (BG-100).
            try (ExecutorService scope = Executors.newVirtualThreadPerTaskExecutor();
                 Stream<Quad> quads = parserBuilder.streamQuads()) {
                normalizedQuads(quads, bmap, bnodeCounter, "b")
                    .forEach(quad -> {
                        quadcount.incrementAndGet();
                        if (quadcount.get() % 100_000 == 0) {
                            logger.info("Loaded {} quads...", quadcount.get());
                        }
                        quadslist.add(quad);
                        // Let an invalid quad abort the write rather than silently skipping
                        // its dictionary accounting (the quad is already in quadslist, so a
                        // skip would only fail later, opaquely, when the index can't locate it).
                        ProcessQuad(quad);
                        if (xvoid != null) {
                            xvoid.add(quad);
                        }
                        if (spatial && isGeoLiteral(quad)) {
                            spatialTasks.add(scope.submit(() -> addSpatial(quad)));
                        }
                    });
            } catch (Exception ex) {
                // Don't swallow a parse/processing failure - that would leave a silently
                // truncated dictionary. Abort the write; Error/OOM still propagate.
                throw new IOException("Failed while parsing/processing RDF source: " + input, ex);
            }
            for (Future<ArrayList<Quad>> task : spatialTasks) {
                ArrayList<Quad> extraQuads;
                extraQuads = Futures.join(task, "collecting spatial results for " + input);
                extraQuads.forEach(q -> {
                    Quad canon = canonicalizeNumericObject(q);
                    quadslist.add(canon);
                    ProcessQuad(canon);
                });
            }
        }
    }

    protected final boolean isGeoLiteral(Quad quad) {
        Node o = quad.getObject();
        return o.isLiteral() && GEO.wktLiteral.getURI().equals(o.getLiteralDatatypeURI());
    }
}
