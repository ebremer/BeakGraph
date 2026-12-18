package com.ebremer.beakgraph.hdf5.jena;

import com.ebremer.beakgraph.core.NodeTable;
import com.ebremer.beakgraph.core.lib.SeqTerms;
import com.ebremer.beakgraph.hdf5.readers.PositionalDictionaryReader;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.apache.jena.graph.Node;

public class SimpleNodeTable implements NodeTable {

    private final PositionalDictionaryReader dict;

    /** Entry-equivalents per direction; override with -Dbeakgraph.nodetable.cache.size. */
    private static final long CACHE_SIZE = Long.getLong("beakgraph.nodetable.cache.size", 1_000_000L);

    /**
     * Cache weight of a node. The cache bound was sized assuming small terms
     * (IRIs, ordinary literals ~ weight 1), but a cached composite (cdt:)
     * literal retains its parsed value - measured ~4.5x its lexical form - so
     * a count-based bound could silently pin gigabytes. Oversized literals
     * count as one entry-equivalent per 256 chars of lexical form instead;
     * typical terms keep the historical one-entry cost.
     */
    static int weightOf(Node n) {
        if (n.isLiteral()) {
            return 1 + (n.getLiteralLexicalForm().length() >>> 8);
        }
        if (SeqTerms.isSeq(n)) {
            // A stored sequence comes back lazy and small, but a query's
            // constant is whole; one entry-equivalent per 16 elements covers
            // both (the elements a lazy one decodes are cached as terms).
            return 1 + (SeqTerms.elements(n).size() >>> 4);
        }
        return 1;
    }

    // The two directions are asked very differently, and are kept differently.
    //
    // An id's term is asked for every value a query reads, and the ids come
    // in the order of the dictionary: pages of consecutive ids (IdNodeCache),
    // where a hit is two reads and a comparison, and nothing is written.
    private final IdNodeCache nodeId2node = new IdNodeCache(CACHE_SIZE);

    // A term's id is asked for the constants of a query and for the values
    // an outer row brings in, which is seldom by comparison, and a term is
    // not a number that could be an index: Caffeine, as before.
    private final Cache<Node, Long> node2nodeIdmap = Caffeine.newBuilder()
            .maximumWeight(CACHE_SIZE)
            .weigher((Node n, Long id) -> weightOf(n))
            .build();

    public SimpleNodeTable(PositionalDictionaryReader dict) {
        this.dict = dict;
    }

    /**
     * SUBJECT and GRAPH both point to the entity dictionary, OBJECT to the
     * hybrid entity + literal wrapper.
     */
    private Node extract(long nodeId) {
        return switch (NodeId.type(nodeId)) {
            case SUBJECT, GRAPH -> dict.getSubjects().extract(NodeId.id(nodeId));
            case PREDICATE -> dict.getPredicates().extract(NodeId.id(nodeId));
            case OBJECT -> dict.getObjects().extract(NodeId.id(nodeId));
            default -> throw new IllegalStateException("Unresolvable NodeId: " + NodeId.toString(nodeId));
        };
    }

    /**
     * Resolves a Node to its packed NodeId. Predicates and entities (G/S/O URIs and
     * blank nodes) occupy SEPARATE id-spaces, so a URI used in both roles - e.g.
     * {@code :p} in {@code :p a rdf:Property} (entity) and in {@code :a :p :b}
     * (predicate) - has a distinct id in each dictionary. With no position context
     * available here, a dual-role URI is resolved predicate-first and returned as a
     * single id.
     * <p>
     * That single answer is safe because a NodeId is always consumed position-aware:
     * a bound variable is turned back into its Node via {@link #getNodeForNodeId}
     * (keyed by the full packed id, so it returns the correct URI no matter which
     * role's id it carries) and then re-located in the dictionary for the position
     * it is used at when the id-spaces differ - see HDF5Reader.resolve.
     * The raw id is never indexed directly into a different id-space.
     */
    private long findInDictionaries(Node n) {
        if (n == null || n.isVariable()) {
            return NodeId.DOES_NOT_EXIST;
        }

        long id;

        // 1. Literals, RDF 1.2 triple terms and RDF-array sequences live in
        // the Object dictionary only (a triple-term band and a sequence suffix
        // of the literals section).
        if (n.isLiteral() || n.isTripleTerm() || SeqTerms.isSeq(n)) {
            if ((n.isTripleTerm() || SeqTerms.isSeq(n)) && !n.isConcrete()) {
                // A variable-containing triple-term PATTERN is not a term; it can
                // never be in any store, and probing the dictionary comparator
                // with embedded variables is undefined. (The iterators route
                // such patterns to unification, never here.)
                return NodeId.DOES_NOT_EXIST;
            }
            if ((id = dict.getObjects().locate(n)) != -1) {
                return NodeId.pack(NodeType.OBJECT, id);
            }
            return NodeId.DOES_NOT_EXIST;
        }

        // 2. If it's a URI, it could be a Predicate OR an Entity (G/S/O)
        if (n.isURI()) {
            // Check Predicates first (it's a much smaller dictionary, so binary search is faster)
            if ((id = dict.getPredicates().locate(n)) != -1) {
                return NodeId.pack(NodeType.PREDICATE, id);
            }
            // If not a predicate, check the universal Entity dictionary (accessed via getSubjects)
            if ((id = dict.getSubjects().locate(n)) != -1) {
                // We default to SUBJECT for entities, but it applies globally to G, S, and O
                return NodeId.pack(NodeType.SUBJECT, id);
            }
            return NodeId.DOES_NOT_EXIST;
        }

        // 3. If it's a Blank Node, it MUST be in the Entity dictionary
        if (n.isBlank()) {
            if ((id = dict.getSubjects().locate(n)) != -1) {
                return NodeId.pack(NodeType.SUBJECT, id);
            }
        }

        return NodeId.DOES_NOT_EXIST;
    }

    @Override
    public long getNodeIdForNode(Node n) {
        // Single cache operation (lookup-or-compute) instead of getIfPresent+put.
        // Misses are cached too: the store is immutable, so absence is permanent,
        // and an uncached miss re-ran up to two dictionary binary searches on every
        // lookup of the same foreign term (VALUES/BIND-heavy queries). The
        // does-not-exist sentinel is deliberately NOT seeded into nodeId2node.
        return node2nodeIdmap.get(n, key -> {
            long nid = findInDictionaries(key);
            if (nid != NodeId.DOES_NOT_EXIST) {
                nodeId2node.put(nid, key);
            }
            return nid;
        });
    }

    @Override
    public Node getNodeForNodeId(long nodeId) {
        if (nodeId == NodeId.NONE) throw new IllegalArgumentException("getNodeForNodeId: NONE");

        // The hit: no key object, no lock. On a miss the dictionary is read and
        // the term kept; two threads that miss the same id both read it, and
        // one of the two equal terms stays. An unresolvable id resolves to
        // null, which is not kept, so it stays a miss (BG-253).
        Node node = nodeId2node.get(nodeId);
        if (node == null) {
            node = extract(nodeId);
            if (node != null) {
                nodeId2node.put(nodeId, node);
            }
        }
        // The reverse map is deliberately NOT seeded here. A dual-role URI has two valid
        // NodeIds (predicate vs entity id-space); writing the reverse mapping from
        // whichever role was reconstructed first would make getNodeIdForNode flip
        // between roles on successive lookups. Leaving the Node -> NodeId mapping
        // owned solely by getNodeIdForNode keeps it deterministic (predicate-first).
        // nodeId2node is keyed by the full packed id, so it stays correct for both roles.
        return node;
    }

    /** Entries the two caches currently hold (pending evictions applied) - tests pin that close() empties them. */
    public long cachedEntries() {
        node2nodeIdmap.cleanUp();
        return nodeId2node.entries() + node2nodeIdmap.estimatedSize();
    }

    @Override
    public void close() throws Exception {
        nodeId2node.clear();
        node2nodeIdmap.invalidateAll();
    }
}
