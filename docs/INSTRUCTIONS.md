# BeakGraph — Instructions

BeakGraph converts RDF datasets into **dictionary-encoded, columnar quad stores** that can be
queried with SPARQL (via Apache Jena) directly from the store — locally or over HTTP range
requests — without loading the graph into memory. One store is one self-contained, immutable
dataset, kept in an HDF5 file (`.h5`) or, the same store, in a Zarr directory (`.zarr`) or a Zarr
ZIP archive (`.zarr.zip`; §4a).

---

## 1. Requirements

| Requirement | Notes |
|---|---|
| Java 25+ | The build targets current JDKs. |
| Maven 3.9+ | Standard build. |
| [Falcon](https://github.com/ebremer/falcon) | The HDF5 and Zarr library, at the version the pom names (`falcon.version`); not on Maven Central yet, so install it into your local Maven repository first (§2). |
| Native HDF5 library | Not needed. Every engine, the disk-based ones (`-method 1`, `4` and `5`) included, reads and writes HDF5 - and Zarr - through pure-Java [Falcon](https://github.com/ebremer/falcon), on any platform Java 25 runs on. |
| Disk workspace | For `-method 1/4/5`: free space on the order of a few times the uncompressed source (see §7). |

## 2. Building

```bash
# Falcon, the HDF5 and Zarr library, is not on Maven Central yet: install it first, at the
# version the pom names as falcon.version - 0.3.0 for BeakGraph 0.20.0
# (git clone https://github.com/ebremer/falcon && cd falcon)
mvn -pl hdf5,zarr -am install

# Library + tests: the self-contained jar (all dependencies shaded; -Dthin for the plain jar)
mvn clean package

# The same jar, as the command-line tool
mvn -Pcmdlinejar clean package
# -> target/BeakGraph-<version>.jar

# GraalVM native binary (the builder JVM takes -Dnative.build.heap, 32G by default)
mvn -Pcmdlinenative clean package
# -> target/beakgraph
```

Run the CLI either from the shaded jar or via your own classpath:

```bash
java -jar target/BeakGraph-<version>.jar -help
```

## 3. Quick start

```bash
# Convert every RDF file under ./data to one .h5 per file under ./out
java -jar BeakGraph.jar -src data/ -dest out/

# Convert one file
java -jar BeakGraph.jar -src data/example.ttl.gz -dest out/example.h5

# Merge an entire tree into ONE store
java -jar BeakGraph.jar -src data/ -dest all.h5 -merge

# The same stores in the Zarr container: one .zarr directory store per file, or one named *.zarr
java -jar BeakGraph.jar -src data/ -dest out/ -zarr
java -jar BeakGraph.jar -src data/ -dest all.zarr -merge

# ... and as Zarr stores of ONE file each: a ZIP archive per file, or one named *.zip
java -jar BeakGraph.jar -src data/ -dest out/ -zip
java -jar BeakGraph.jar -src data/ -dest all.zarr.zip -merge

# Serve a store as a SPARQL endpoint on port 8888
java -jar BeakGraph.jar -endpoint out/example.h5 -port 8888

# Serve a whole directory of stores as W3C LWS storage (writes <dir>/beakgraph.ttl.gz)
java -jar BeakGraph.jar -endpoint out/ -port 8888
```

## 4. Command-line reference

| Option | Default | Description |
|---|---|---|
| `-src <path>` | — | Source file **or** directory tree. Directories are walked recursively; every supported RDF file (see §5) is converted. |
| `-dest <path>` | — | Destination. Required with `-src`. In per-file mode: the directory mirroring the source tree with `.h5` extensions (`.zarr` with `-zarr`, `.zarr.zip` with `-zip`). With `-merge`: the one store to write - a name ending in `.h5`/`.hdf5` is the HDF5 file, one ending in `.zarr` the Zarr store, one ending in `.zip` the Zarr store in a ZIP archive (missing parents are created); anything else (an existing directory, a trailing separator, or no such suffix) is a directory that receives `merged.h5` (`merged.zarr` with `-zarr`, `merged.zarr.zip` with `-zip`). |
| `-method <0-5>` | `0` | Conversion engine — see §6. |
| `-cores <n>` | `4` | Threads used **inside** one conversion by `-method 2`, `3`, `4` and `5` for the build stages. Each document's parse adds one Jena producer thread, and with `-spatial` the per-geometry augmentation runs on JDK virtual threads outside that budget. (Programmatic builders of methods 4/5 default to all available processors; the CLI to 4.) |
| `-threads <n>` | `1` | Number of conversions run **at once** (per-file mode). Each conversion gets its own `-cores` budget — total CPU ≈ `threads × cores`, plus the parser and spatial threads noted under `-cores`. |
| `-merge` | off | Merge **all** sources under `-src` into ONE store at `-dest` (if `-dest` is an existing directory, writes `<dest>/merged.h5`). Blank nodes stay distinct per source document, and so do relative references: each document's `<>` and relative links are stored relative to `-src` (`<>` in `a/x.ttl` becomes `a/x.ttl`, its `<img.png>` becomes `a/img.png`), so the merged store serves them below its own URL as the source tree was laid out. Works with every `-method`. |
| `-force` | off | Per-file mode: rebuild destination stores that already exist instead of skipping them (the default skip is what makes a re-run resume). |
| `-zarr` | off | Write each store in the **Zarr container** - a Zarr v3 directory store, `<name>.zarr` - instead of one HDF5 file, `<name>.h5`. It decides the names this run makes up (per-file mode, `<dest>/merged.zarr`, `<name>.zarr` in an existing directory); a `-dest` that itself ends in `.zarr` is a Zarr store without it, and one that ends in `.h5`/`.hdf5` an HDF5 file with it. Works with every `-method`. See §4a. |
| `-zip` | off | Write each store as a **Zarr store in one file** - a ZIP archive, `<name>.zarr.zip`, whose entries are not compressed - instead of one HDF5 file. It decides the names this run makes up, as `-zarr` does (and wins over it); a `-dest` that itself ends in `.zip` is such an archive without it. While it is written a store takes up to its own size again beside the destination. Works with every `-method`. See §4a. |
| `-void` | off | Generate the VoID/SD statistics graph (`urn:x-beakgraph:void`) with **exact** in-memory counting (RAM grows with distinct terms). Mutually exclusive with `-voidsketch`. |
| `-voidsketch` | off | Generate the statistics graph with **bounded memory**: exact up to 65,536 distinct nodes per counter, then HyperLogLog estimates (~0.8% error, deterministic). Recommended for `-method 1/4/5`. Mutually exclusive with `-void`. |
| `-voidbase <iri>` | `urn:x-beakgraph:dataset` | With `-void`/`-voidsketch`: the IRI of the `sd:Dataset` resource the statistics graph describes (programmatic builders: `setVoidDatasetIri`). |
| `-spatial` | off | Build the Hilbert-curve spatial index for `geo:wktLiteral` geometry (adds the `urn:x-beakgraph:Spatial` graph). |
| `-features` | off | Also derive 2-D shape features (area, axes, …) for each geometry. Implies work under `-spatial`. |
| `-rdfarray true\|false` | off (or what `jena.rdfarray` says) | RDF-array sequences on or off. On, a Turtle or TriG collection `( 1 2 )` is one sequence term, SPARQL has SPARQL-array, and stores are format v7 (v8 with `-arrays-only`); `-arrays`, `-arrays-only` and `-seqindex` need it on. Off, the default, BeakGraph reads RDF and SPARQL as a build without rdf-array does: a Turtle or TriG collection is an `rdf:first`/`rdf:rest` list and `()` is `rdf:nil`, N-Triples and N-Quads refuse `(`, SPARQL reads its collections as lists too and refuses the rest of SPARQL-array (gaps, `undef` in a collection, `UNNEST`, `isSEQ`, `SEQLEN`, `SEQ`, `s[i]`, slices, `IN ?seq`), and a build refuses a sequence term and stamps its store format **v6**, which builds before v7 read. Reading a store is the same either way: a v7 store's sequences still read with it off. |
| `-jsonLdRemote` | off | Let JSON-LD sources fetch `http(s)` `@context` references (30 s timeout, cached per document). Off by default: a context is loaded from the source tree - a relative reference (`"@context": "context.jsonld"`) resolves next to the document (below `-src` for `-merge`), a `file:` reference must stay inside that tree - and a remote reference fails the file with a message naming it. |
| `-workdir <dir>` | dest dir | Spill workspace for the disk-based writers (`-method 1`, `4` and `5`). Put this on your fastest disk. |
| `-spillMB <n>` | heap/8 (method 1), heap/16 (4, 5) | Disk-based writers: megabytes of parsed terms each of the three term sorters (graph, subject, object) buffers before spilling a sorted run, **whatever the record count**. This is the bound that keeps multi-KB literals (WKT geometry, long strings) from exhausting the heap; the defaults keep all three sorters within about 3/8 of the heap. |
| `-termSpillBatch <n>` | 262144 (1), 524288 (4, 5) | Disk-based writers: (term, row) records buffered per term sorter before a run spills. A run spills at the record cap *or* the byte budget, whichever comes first. |
| `-idSpillBatch <n>` | 2M (1), 4M (4, 5) | Disk-based writers: numeric id / quad records buffered per sorter before a run spills (16 bytes each, two buffers while sorting). |
| `-mergeFanIn <n>` | 64 (1), 128 (4, 5) | Disk-based writers: spill runs merged per pass (at least 2). Bigger means fewer merge levels and more open files. |
| `-huge` | off | Legacy shorthand for `-method 1`. An explicit `-method` takes precedence. |
| `-export <fmt>` | — | **Export mode**: dump the BeakGraph(s) at `-src` back to RDF instead of converting. Formats: `NT`, `NQ`, `JSON-LD`, `TTL`, `TRIG` (case-insensitive). Output lands next to each store with the same name and the format's extension. See §5a. |
| `-compress` | off | gzip the `-export` output (adds `.gz` to the file name). |
| `-verify <path>` | — | **Verify mode**: integrity-check the store at `<path>`, or every store under it when `<path>` is a directory (recursive: `.h5`/`.hdf5` and `.zarr.zip` files, `*.zarr` directories). One `OK`/`FAIL` line per store plus a summary; exit code `2` if any store is damaged. See §5b. |
| `-deep` | off | With `-verify`: additionally check the whole dictionary order, materialize every triple of every graph through GSPO, reconcile against the index-derived counts, and re-derive the same rows through GPOS (reads the bulk of each file). |
| `-status` | off | Progress bar (per-file mode) and end-of-run counters. |
| `-endpoint <store \| dir>` | — | Serve instead of converting: a single store (an `.h5` file, a `.zarr` store or a `.zarr.zip` archive) as a SPARQL endpoint at `/rdf`, or a **directory** as W3C LWS storage (see "Serving a directory" below). |
| `-port <n>` | `8888` | HTTP port for `-endpoint`; `0` picks a free port. |
| `-base <url>` | derived per request | Public base URL for the links and IRIs `-endpoint` advertises, e.g. `https://data.example.org/`. By default each response uses the scheme, host and port the client reached the server on (`Forwarded` / `X-Forwarded-*` headers from a reverse proxy are honoured); set this only behind a proxy that does not forward the original host. |
| (protocol) | — | `-endpoint` honours the SPARQL 1.1 Protocol dataset parameters `default-graph-uri` and `named-graph-uri` (repeatable); when present they replace the query's own `FROM` / `FROM NAMED` clauses, and an absent graph name yields an empty dataset rather than an error. |
| `-timeout <n>` | `30` | Per-query wall-clock limit in seconds for every SPARQL endpoint the server exposes (the single-store `/rdf` endpoint, every store's queries in directory mode, and directory mode's `/rdf` metadata dataset, where Fuseki enforces it); a query over the limit is cancelled and answered with HTTP 503. `0` disables the limit. The limit bounds time, not memory: CONSTRUCT / DESCRIBE results are streamed for Turtle and N-Triples and capped for JSON-LD and RDF/XML (`beakgraph.query.construct.max.triples`, below); Graph Store `GET /rdf/data` in directory mode returns the whole metadata graph, whose size is the number of served files, not the data. Note: queries that expand large composite (`cdt:`) literals with `UNFOLD`, or compare them by value, parse the whole literal in RAM (~1 µs per element) and can hit this limit — raise it for CDT-heavy workloads. |
| `-version` / `-v` | — | Print version and exit. |
| `-help` | — | Usage text. |

**Exit codes:** `0` success · `1` bad arguments / missing paths · `2` at least one conversion failed
(each failure is also logged with its cause; per-file mode continues past failures, and a
subdirectory the walk cannot list - an ACL-denied folder, a Windows profile junction, a
junction cycle - is logged, counted as "Unreadable (skipped)" and skipped). `-verify` uses
the same scheme: `2` means at least one damaged file.

Existing destination stores (a non-empty file, or a Zarr store directory) are **skipped** in
per-file mode (logged, counted as "Skipped (existing)" in the summary and *not* as successful
conversions; pass `-force` to rebuild them); `-merge` always rebuilds its destination. When `-src`
is a single file, `-dest` names the output store itself, or, if it is an existing directory (and not
a `*.zarr` store), the directory to write `<name>.h5` into. Sources that differ only by RDF extension
(`a.ttl`, `a.nt`) map to the same `a.h5`: the first in path order is converted and the rest are
reported and counted as failed. All writers build beside the destination - a sibling `*.tmp` file,
or for a Zarr store a sibling directory - and publish with an atomic rename (a Zarr directory store
is moved into place complete, but not in one step: §4a)
(if the destination cannot be replaced — on Windows a store that a reader has memory-mapped refuses
the move — the finished build is kept as `<dest>.new` and the error says so; move it into place once
the reader is closed) —
a failed or interrupted build never corrupts a previous good store.

## 4a. Containers: HDF5 or Zarr

A store is groups, named byte arrays and integer attributes. It is kept in one of two containers - the
second in two forms - and it is the same store in each: the same arrays byte for byte, the same
attribute values, the same format version (SPECIFICATIONS.md §3 and §3a):

| | HDF5 (the default) | Zarr (`-zarr`, or a destination named `*.zarr`) | Zarr in one file (`-zip`, or a destination named `*.zip`) |
|---|---|---|---|
| On disk | one file, `name.h5` | one directory, `name.zarr`: about 130 files for a store, a `zarr.json` and one chunk file per array | one ZIP archive, `name.zarr.zip`: the directory store's files as its entries, none compressed |
| An array | a contiguous dataset | a Zarr v3 array of `uint8`, uncompressed, in one chunk (several of at most 1 GiB past 1 GiB) | the same array, its chunk an entry |
| Local reads | the file memory-mapped once | every chunk file memory-mapped when the store is opened | every chunk memory-mapped where it lies in the archive |
| Over HTTP | by ranges of the one file | by ranges of each chunk (a URL that ends in `.zarr`) | not read over HTTP: serve the directory, or an `.h5` |
| Readable by | any HDF5 tool (HDFView, h5py) | any Zarr v3 tool (zarr-python, Falcon), as arrays of bytes | the same tools, through their ZIP stores; and any unzip, which gives back the directory store |

Every command takes any of them: `-verify`, `-export` and `-endpoint` accept a `*.zarr` directory or a
`*.zarr.zip` archive as one store, and where they walk a tree they find the `.h5`/`.hdf5` files, the
`*.zarr.zip` archives and the `*.zarr` directories (which hold a `zarr.json`) and do not walk into a
store. A store named outright is opened by what it is - a directory, a ZIP archive, an HDF5 file -
whatever it is called. The API is the same too: `BG.getBeakGraph(path)` opens any of the three, a
writer given a destination named `*.zarr` writes the directory and one named `*.zip` the archive, and
`BG.getBeakGraph(URI)` opens a store on a web server: a URL whose path ends in `.zarr` as a Zarr store,
any other as an HDF5 file.

What to know about the Zarr container:

* **Same answers, same speed.** The readers work on the same memory-mapped bytes in both.
  Opening a Zarr store maps one file per array instead of one file, which costs a few
  milliseconds more.
* **A store is replaced whole**, as a file is: it is built in a directory beside its destination
  and moved into place complete, so there is never half a store at the destination. A directory
  cannot be swapped for another in one step, so for an instant during a rebuild there is no store
  there. On Windows a store that a reader has open cannot be replaced (its files are mapped): the
  finished build is kept as `<dest>.new`, as for a file.
* **A build only ever replaces a Zarr store or an empty directory.** A destination that is a directory
  of anything else is refused before the build starts.
* **Arrays past 1 GiB** are cut into several chunks (most Zarr implementations, Falcon among them,
  hold a chunk in one buffer of under 2 GiB). Each chunk is mapped, and a value is read straight from
  the chunk it lies in, as from the one mapping of an HDF5 dataset; what it costs over one mapping is
  finding the chunk. `beakgraph.zarr.chunk.max` lowers the size a writer cuts at, for a reader that
  wants smaller chunks.
* **One file.** A `*.zarr.zip` archive is the directory store with its files as entries, written
  without compression so that an entry is the chunk's bytes: it is memory-mapped and queried like the
  directory, at the same speed, and is one file to copy and publish, as an `.h5` is. `unzip` gives the
  directory store back, and `zip -r0` (no compression) of a directory store's *contents* makes an
  archive BeakGraph reads; one zipped with compression is refused, with a message that says so. The
  writer builds the directory beside the destination and then packs it, removing each file as it is
  packed: a build needs the store's size once more on disk only for its largest chunk, and its time
  grows by one copy of the store. The same store is the same archive, byte for byte.
* **Over HTTP.** A directory store on any web server or object store that answers range requests is
  queried in place: `BG.getBeakGraph(URI.create("https://host/data/store.zarr"))`, or the same URL as
  a key of the reader pool. Opening reads one document (the root's `zarr.json`); each array is then
  read a block at a time, as it is needed, through ONE cache for the whole store
  (`beakgraph.zarr.cache.block` bytes a block, `beakgraph.zarr.cache.blocks` blocks: 32 MiB a store
  that is open, by default). Nothing is asked about a chunk but the ranges read of it: its size is the
  array's to say, and the answer to its first range gives the validator the later ones are pinned to, so
  a chunk replaced on the server while the store is open fails the read, loudly, and never mixes two
  stores. A chunk the server does not have reads as zeros, as the format says; one that is not the size
  its array declares is an error. A query string in the URL (a presigned or SAS URL) is sent
  with every request and kept out of messages, logs and the graph's name. A store in a ZIP archive is
  not read over HTTP. `com.ebremer.beakgraph.store.ZarrStore.open(store, name)` reads a store from any
  other Falcon `Store` (S3 through Falcon's `s3` module, memory) through the same cache.
* **In a storage directory.** `-endpoint <directory>` serves a `*.zarr` store as the one store it is
  (see "Serving a directory" below).

### Serving a directory (LWS storage mode)

`-endpoint <directory>` serves the directory tree as a
[W3C LWS](https://github.com/w3c/lws-protocol) storage at `/`: every file is retrievable (with
HTTP range support), containers are listed, and every store - an `.h5`/`.hdf5` file, a `*.zarr.zip`
archive, a `*.zarr` directory - answers SPARQL at its own URL
(`GET <store>?query=...` or a `POST` with the query) through a pool of readers
(`beakgraph.pool.*` below). A Zarr store's directory is listed as ONE data resource, as an `.h5` file
is, not as a container of its files: a plain `GET` of it returns the document it is opened from (its
root `zarr.json`, which is also what its listed size and modification time are those of), and the
keys below it - each node's `zarr.json` and each array's chunks, and nothing else that may lie in the
directory - are served whole or by range, so that the store can be read in place from another
BeakGraph (`BG.getBeakGraph(URI.create("http://host:8888/dir/store.zarr"))`), as an `.h5` is by its
ranges. A metadata model describing the tree is served by Fuseki at `/rdf`
(read-only) and `/sparql` is the query UI. On first start the server generates that model and
**writes it into the served directory** as `beakgraph.ttl.gz` - the directory must be writable
(if the write fails the freshly generated model is still served, with a warning). The model is
kept current afterwards: files added, replaced or removed while the server runs are picked up
(`beakgraph.lws.refresh.seconds`), and the cache is validated against the directory on every
start; delete the file to force a full regeneration. Hidden entries (a dot-name, or the platform's
hidden attribute) and top-level entries named like a fixed route (`description`, `sparql`, `rdf`,
`HalcyonStorage`) are not indexed - the routes would answer first. Container listings report each
file's live size and modification time; a file replaced since the last scan is picked up on the next
scan. In single-store mode (`-endpoint` naming one store) the LWS surface is empty (every path but
`/rdf` and `/sparql` answers 404).

The storage follows the read side of the
[LWS Protocol 1.0](https://w3c.github.io/lws-protocol/lws10-core/) editor's draft of 2026-11-09.
`/description` is the storage URI: it serves the storage description (`application/lws+cid`,
whose `StorageRoot` service is `/`), and every response links it with
`rel="https://www.w3.org/ns/lws#storage"`. Containers answer `application/lws+json` (the same
body as `application/ld+json` / `application/json`; HTML for browsers, Turtle on request) with
`id`, `type`, `totalItems` and `items` - each with `id`, `type`, `format`, `size` and `modified` -
and paginate through `first` / `next` / `prev` / `last` Link headers above 5 members. Asked for
in the LWS profile (`text/turtle; profile="https://www.w3.org/ns/lws/v1"`, or the same for
`application/ld+json`), a container answers exactly the RDF of its `application/lws+json` body and
echoes the profile; plain Turtle is the metadata model's listing plus navigation. Each
resource's links (`type`, `up`, `linkset`, storage) are also an RFC 9264 linkset at
`<resource>.meta`. Every response carries an ETag and Last-Modified, conditional requests are
honoured, and errors are RFC 9457 problem details. The storage is read-only by design: PUT, PATCH,
DELETE and POST (other than a SPARQL query to a store) answer 405 with an `Allow` header, so
linksets advertise `GET, HEAD, OPTIONS` rather than the PATCH a writable LWS server offers, and
authentication, notifications and access requests are not provided (see "Deployment and trust
model"). The `/rdf` metadata model uses the LWS vocabulary: `lws:items`, `lws:totalItems`,
`dcterms:format`, `dcterms:modified` and `schema:size`.

### Deployment and trust model

The endpoint is **unauthenticated and read-only by design**: every route serves GET/HEAD (and query
POST) only, no SPARQL Update or Graph Store write is registered in either mode, and SPARQL
`SERVICE` federation is enabled so queries can join against other endpoints. Run it behind
whatever authenticates and authorises your users (a reverse proxy, the application that embeds
it); those concerns are deliberately not built in here. If such a front end answers 401 on the LWS
surface, the current LWS draft requires that response to carry `WWW-Authenticate` with a
`resource_metadata` parameter (RFC 9728 protected resource metadata) and the
`rel="https://www.w3.org/ns/lws#storage"` Link. Put only data you are willing to serve
under `-endpoint`: everything not hidden or reserved is listed and downloadable, and every store
answers arbitrary read queries (bounded by `-timeout`). The server listens on all interfaces.

### Document-relative IRIs

Stores keep document-relative references (`<>`, `<sibling.png>`, `<../up.png>`, `</root>`)
**unresolved** (SPECIFICATIONS.md §9.2) and resolve them at query time against the URL the
store is served from: in directory mode against each request's URL, so a store served at
`https://host/data/x.h5` answers `<>` as that URL and `<sibling.png>` as
`https://host/data/sibling.png`; the single-file endpoint resolves against `<base>/rdf`.
Sibling references therefore keep their meaning only when the served location mirrors the
source tree (per-file conversion mirrors `-src` into `-dest`; the layout of a storage root is
the operator's responsibility). `-merge` stores each document's references relative to `-src`
(`<>` of `a/x.ttl` becomes `a/x.ttl`), so identical relative references in different documents
stay distinct resources - unlike blank nodes, which are simply scoped per document. `-export`
writes the relative forms verbatim unless `-base <URL>` is given; N-Triples / N-Quads cannot
carry them, so exporting such a store as NT/NQ without `-base` fails with a message naming the
option (§5a).

## 5. Supported source formats

Turtle `.ttl`, N-Triples `.nt`, N-Quads `.nq`, TriG `.trig`, RDF/XML `.rdf`, JSON-LD `.jsonld` —
each also as gzip (`.ttl.gz`, …) or zip (`.ttl.zip`, …; the first non-directory zip entry is read).
Named graphs require a quad-capable syntax (TriG / N-Quads). Files with other extensions are
counted and skipped.

**Collections.** By default (rdf-array off) a Turtle or TriG collection `( 1 2 3 )` is an
`rdf:first`/`rdf:rest` list, as in stock Jena. With `-rdfarray true` it is one RDF-array sequence term,
and N-Triples and N-Quads read sequence terms too. RDF/XML's `rdf:parseType="Collection"` and
JSON-LD's `@list` are lists either way.

**JSON-LD is not streamed.** Jena has no streaming JSON-LD parser: the whole document is loaded and
expanded by Titanium before its first quad is emitted, so heap is proportional to the (decompressed)
document times its expansion factor. The disk-based engines (`-method 1/4/5`) therefore bound RAM per
JSON-LD *document*, not per quad count (they log a warning naming the file), and `-method 5` parses
JSON-LD documents one at a time rather than `-cores` at once. Convert bulk JSON-LD to N-Quads first
(`riot --output=nq big.jsonld > big.nq`).

**JSON-LD `@context` references** are loaded from the source tree: a relative reference resolves
next to the document (relative to `-src` for `-merge`, so `../shared/ctx.jsonld` works inside the
tree), and a `file:` reference must name a file inside that tree. A reference that climbs above the
tree, and any `http(s)` reference, fails the file with a message naming the reference - a downloaded
document must not turn the converter into a network or file-system client. Pass `-jsonLdRemote` to
fetch remote contexts (30 s timeout), or keep a local copy next to the document and reference it
relatively.

## 5a. Exporting a BeakGraph back to RDF

```bash
java -jar BeakGraph.jar -src data.h5 -export NQ                 # -> data.nq
java -jar BeakGraph.jar -src data.h5 -export TTL -compress      # -> data.ttl.gz
java -jar BeakGraph.jar -src stores/ -export NT                 # every store under stores/
java -jar BeakGraph.jar -src data.zarr -export NQ               # a Zarr store: -> data.nq beside it
java -jar BeakGraph.jar -src data.zarr.zip -export NQ           # a Zarr archive: -> data.nq beside it
```

* `-src` may be one `.h5`/`.hdf5` file, one `*.zarr` store, one `*.zarr.zip` archive, or a
  directory tree (every `.h5`/`.hdf5` and `.zarr.zip` file and every `*.zarr` store under it
  exports, the same rule `-verify` uses). `a.h5`, `a.zarr` and `a.zarr.zip` in one directory export
  to the same `a.nq`: keep them apart.
* **Automatic quad upgrade**: if `TTL` or `NT` is requested but the store holds named
  graphs beyond the default graph, the format silently upgrades to its quad form
  (`TTL -> TRIG`, `NT -> NQ`) and the extension follows.
* BeakGraph's **internal metadata graphs** (`urn:x-beakgraph:void` statistics and the
  `urn:x-beakgraph:Spatial` index) are derived build artifacts: they are excluded from
  the export and from the named-graph decision, so a plain-triples store round-trips
  to plain triples.
* NT/NQ/TTL/TRIG exports stream (any store size); JSON-LD has no streaming writer and
  materializes the dataset in memory - use NQ/TRIG for bulk dumps.
* JSON-LD has no syntax for RDF 1.2 triple terms or RDF-array sequences: a store holding them is
  refused for `-export JSON-LD` (a counted failure, no output file), exactly as the SPARQL endpoint
  refuses JSON-LD results containing them. Export such stores as NT, NQ, TTL or TRIG.
* Writes are atomic (`.tmp` then rename); an existing export is replaced.

Stores keep document-relative IRIs (`<>`, `<sib.png>`, `<../x>`) in relative form. Pass
`-base <URL the store is served from>` to resolve them on export; N-Triples / N-Quads cannot carry
relative IRIs, so exporting such a store as NT/NQ without `-base` fails with a message naming the
option, while TTL/TriG/JSON-LD write them as stored (with a warning). BeakGraph's own metadata graphs
(`urn:x-beakgraph:void`, `urn:x-beakgraph:Spatial` and the spatial `urn:x-beakgraph:grid:*` tiles)
are never exported and never force a triples store up to a quads syntax.

## 5b. Verifying BeakGraph files

```bash
java -jar BeakGraph.jar -verify data.h5                 # one file
java -jar BeakGraph.jar -verify stores/                 # every .h5/.hdf5 and .zarr.zip file and *.zarr store under stores/, recursive
java -jar BeakGraph.jar -verify data.zarr -deep         # one Zarr store
java -jar BeakGraph.jar -verify stores/ -deep           # + full data-level pass
```

Run this before publishing stores into served storage: a truncated or partially copied
`.h5` otherwise opens fine and only fails later, at query time, when a query first
touches the damaged region (index loading is lazy).

* **Structural pass (default)**: opens each store with the real reader stack - the
  container (HDF5 superblock, or the Zarr root `zarr.json`), `.BG` group, format version, dictionaries - then force-loads both indexes
  (`GSPO`, `GPOS`) and enumerates the graph list. This maps every dataset the readers
  use, so stores cut off anywhere in metadata or data extents are caught. A non-empty
  store must contain *both* indexes (every `?s :p ?o` query needs GPOS), every index
  level must have its bitmap and id datasets with equal row counts, and a declared
  `numEntries × width` - or, for a block-structured id sequence, the blocks its directory
  declares - that the stored bytes cannot hold fails the open. A sample of
  each dictionary section (128 ids) must be in comparator order and findable again by
  the readers' binary search - a store sorted under a drifted comparator extracts fine
  but answers every concrete-term lookup with nothing.
* **`-deep`**: additionally checks the whole dictionary order, streams every triple of
  every graph through GSPO (resolving all terms through the dictionaries), reconciles
  the count against the index structure, and then walks GPOS: its row count, one
  predicate-bound scan per predicate and a sample of `?s p o` probes must agree with
  what GSPO produced - so corruption inside either index's data region is caught.
  Reads most of the file; budget roughly export-NT time per file.
* Output: one `OK`/`FAIL` line per store, with its format version (failures list their
  reasons), then `Verified N file(s): M OK, K FAILED` (`(deep)` after `file(s)` with
  `-deep`).
* **Exit codes**: `0` all stores pass · `1` nothing to verify (or bad path) · `2` at
  least one store is damaged. Verification continues past failures, so one run reports
  every bad store in a tree.
* A store named explicitly is verified whatever it is called (it is opened by what it is:
  a directory, a ZIP archive, an HDF5 file); directory scans pick up `*.h5`, `*.hdf5` and
  `*.zarr.zip` files and `*.zarr` directories that hold a `zarr.json` (case-insensitive),
  and do not walk into a Zarr store. Empty files are reported as damaged.

## 6. Choosing a conversion method

| `-method` | Engine | Memory | Parallelism | Use when |
|---|---|---|---|---|
| `0` | Sequential in-memory | Whole input on heap | none | Small files, maximum simplicity. |
| `1` | Disk-based (`huge`) | **Bounded** by spill batches (records *and* bytes; JSON-LD sources excepted, §5) | none | Input too big for RAM. |
| `2` | Parallel in-memory | Whole input on heap | `-cores` | Medium files, faster than 0. |
| `3` | **Ultra** in-memory | Whole input on heap | `-cores` | Fastest option **for data that fits in RAM**: parallel parse, O(1) id maps, radix-sorted packed keys, parallel index emission. |
| `4` | **hugeUltra** disk-based | **Bounded** by spill batches (records *and* bytes; JSON-LD sources excepted, §5) | `-cores` | Multi-billion-quad builds: the `-method 1` pipeline on parallel machinery — background radix-sorted spills, packed primitive keys, grouped term runs, concurrent stages. |
| `5` | **plaid** disk-based | **Bounded** by spill batches (records *and* bytes; JSON-LD sources excepted, §5) | `-cores` | Method 4 **plus parallel multi-file ingest**: up to `-cores` source documents parse concurrently. The fastest option for `-merge` over many files. |

Rules of thumb: fits comfortably in heap → `-method 3`. Doesn't fit and merging many files →
`-method 5`; doesn't fit, single giant file → `-method 4`.
Methods 0/1/2 remain for compatibility, minimal-dependency, and low-memory-machine cases.

For per-file batch conversion of MANY small files, prefer `-threads N` (parallel conversions)
over large `-cores`; for one big file, all the parallelism comes from `-cores`.

## 7. Very large builds (`-method 4`/`5`, 10⁹–10¹¹ quads)

```bash
java -Xmx32g -jar BeakGraph.jar \
     -src shards/ -dest giant.h5 -merge \
     -method 5 -cores 32 -workdir /nvme/scratch -status
```

* **Workspace**: budget roughly 3–5× the uncompressed source on `-workdir`; use NVMe.
  The workspace is a temp directory created per build and removed afterwards.
* **Heap feeds spill batches, not data**: RAM stays bounded regardless of quad count (JSON-LD
  sources excepted, §5), but bigger sort runs mean fewer merge levels and much less disk churn.
  A term run spills at `-termSpillBatch` records **or** at `-spillMB` megabytes of parsed terms,
  whichever comes first - the byte budget is what keeps multi-KB WKT literals from pinning
  gigabytes (three term sorters are live at once; the defaults keep them within ~3/8 of the
  heap). With a big heap raise `-spillMB` and `-idSpillBatch` (each id record costs 16 bytes × 2
  buffers while sorting); programmatic users have `setTermSpillBytes` / `setTermSpillBatch` /
  `setIdSpillBatch` / `setMergeFanIn` on every disk-based builder. A sorter level of
  `-method 4/5` merges at most `min(cores, 1024 / (fanIn + 1))` run groups at a time
  (`setMergeConcurrency`), so open files stay near 1024 and live records near
  `concurrency x termSpillBatch` however many runs a level holds. The sorted columns are then
  merged into the dictionaries in ranges of the term order, up to `-cores` of them at once: an
  open range holds one file per run of a column, and a column never has more files open than its
  merges may (so fewer ranges run at once when a column is left with close to `fanIn` runs).
* **Shard your input**: `-merge` over many files is the natural way to feed 100B quads.
* **Paths**: `-dest` and `-workdir` may be any path the file system takes. The writers probe
  the exact output path before parsing and refuse to start if it cannot be written, instead
  of failing after the sort.
* **Statistics are opt-in**: no VoID/SD graph is written unless you pass `-void` (exact,
  in-memory) or `-voidsketch` (bounded memory via HyperLogLog). Readers use the VoID
  statistics for join reordering when present and fall back to a fixed heuristic when
  absent - for big builds, `-voidsketch` buys statistics-driven query optimization at
  ~64 KiB per counter instead of holding the dictionary on the heap. The graph's
  `sd:Dataset` resource is `urn:x-beakgraph:dataset` unless `-voidbase <iri>` names it.
* Blank nodes are scoped per source document (labels are not preserved in the output format;
  readers regenerate labels from dictionary ranks).
* **Native binary** (`mvn -Pcmdlinenative`): it runs every engine and takes Substrate VM's
  default heap; raise it per run with `beakgraph -XX:MaxHeapSize=16g ...` (the equivalent of
  `java -Xmx16g`).

## 8. Programmatic use

Every engine is a `BeakGraphWriter` with the same builder shape:

```java
UltraHDF5Writer.Builder()                    // or any engine's Builder() - classes below
    .setSource(new File("data.ttl.gz"))      // or .setSources(List<File>) for a merge
    .setDestination(new File("data.h5"))
    .setSpatial(false)
    .build()
    .write();
```

A destination named `*.zarr` is written in the Zarr container (§4a), by every engine, and one named
`*.zip` as that Zarr store in a ZIP archive; any other name is an HDF5 file. The classes keep the
names of the container they were first written for. `BG.getBGWriterBuilder()` is the `-method 0`
builder.

Classes: `hdf5.writers.HDF5Writer` (0) · `huge.HugeHDF5Writer` (1) ·
`hdf5.writers.parallel.ParallelHDF5Writer` (2) · `hdf5.writers.ultra.UltraHDF5Writer` (3) ·
`hdf5.writers.hugeUltra.HugeUltraHDF5Writer` (4) · `hdf5.writers.plaid.PlaidHDF5Writer` (5).

Inputs are files (`setSource` / `setSources`); write an in-memory `Dataset` to TriG or
N-Quads first.

Reading:

```java
try (BeakGraph bg = new BeakGraph(new HDF5Reader(new File("data.h5")))) {
    Dataset ds = bg.getDataset();   // query with Jena/ARQ as usual
}
```

`HDF5Reader` opens a store in any container - an HDF5 file, a Zarr directory, a Zarr ZIP archive -
by what is at the path, whatever it is called; `BG.getBeakGraph(file)` does the same in one call.

Document-relative IRIs (`<>`, `<image.png>`) are stored as written. Give the graph the
URL the store is served from and they resolve against it in query results, patterns and
`find()`, exactly as the SPARQL endpoint resolves them:

```java
URI base = URI.create("https://data.example.org/doc.ttl.h5");
try (BeakGraph bg = new BeakGraph(new HDF5Reader(new File("doc.ttl.h5")), base, base)) {
    ...   // SELECT * { <https://data.example.org/doc.ttl.h5> ?p ?o } finds the document
}
```

A store opened over HTTP (`BG.getBeakGraph(new HTTPSeekableByteChannel(url))`, or
`BG.getBeakGraph(uri)` for an `.h5` file or a `.zarr` store) uses its own
URL as the base by default; a local file has no base unless one is given, so its relative
IRIs come back as stored.

### System properties

The read path caches aggressively over the immutable store; defaults suit most
workloads, and each cache knob trades heap for repeated-lookup speed. The table also
holds the knobs of the endpoint, of remote reads and of the writers:

| Property | Default | What it bounds |
|---|---|---|
| `beakgraph.nodetable.cache.size` | `1000000` | Node ⇄ NodeId **entry-equivalents** per direction, per open reader (query bind/materialize path). Ordinary terms cost 1; an oversized literal costs 1 per 256 chars of lexical form, so composite (`cdt:`) literals — whose cached nodes retain their parsed values (~4.5× the text) — cannot silently pin unbounded heap. NodeId → Node keeps the terms of 16 consecutive ids on a page and, once over the bound, drops whole pages until a tenth of it is free; Node → NodeId is a Caffeine cache. |
| `beakgraph.dict.search.cache.size` | `65536` | Term → dictionary-position **entry-equivalents** per dictionary section (locate/search results, hits and misses; same oversized-literal weighting as above). |
| `beakgraph.fcd.cache.blocks` | `4096` | Decoded front-coded string blocks per FCD section, in blocks of ordinary strings (each block holds `blockSize`, typically 16, strings). The bound is by weight: a string costs 1 plus 1 per 256 characters, so a section of large literals (WKT polygons, long text) keeps proportionally fewer blocks resident. |
| `beakgraph.ffm.threshold` | `0` on a JVM, `2147483647` in the native binary | Dataset size in bytes up to which BeakGraph reads a memory-mapped dataset through a ByteBuffer view of its FFM memory segment instead of the segment itself. At `0` every dataset is read through its segment: on a JVM that is as fast on current-format stores and about twice as fast on the linear scans of format v2 stores. The native binary reads through the view by default, because it measured 20-30% slower through the segment in `-verify -deep` and `-export`. Datasets past 2 GiB are always read through their segment. |
| `beakgraph.graphvar.fastpath` | `true` | `GRAPH ?g { ... }` over patterns, also under `FILTER`, `OPTIONAL` and `UNION`, is answered by one walk over the named graphs on ids. `false` leaves every such block to Jena's operator, which executes it anew in each graph: the same rows, several times slower on a store of many graphs. For diagnosis. |
| `beakgraph.group.fastpath` | `true` | `GROUP BY` and the aggregates `COUNT`, `SUM`, `AVG`, `MIN` and `MAX` over patterns the id-level engine reads (also under `FILTER`, `OPTIONAL` and `UNION`; in one graph, under `GRAPH ?g`, or a union of such) are computed on the rows' ids by the threads that read them. `false` leaves every group to Jena's operator over the same rows: the same answers, on one thread. For diagnosis. A `SUM` or `AVG` of `xsd:double` or `xsd:float` values is added in another order by workers than by one thread, and can differ in its last digits. |
| `beakgraph.group.handoff` | `4096` | How much a group reads on the thread that asked before the graphs left are divided among workers: rows read at any step of the pattern, a graph visited counting as four. Workers are started only as far as each would have this much to do. |
| `beakgraph.group.flush` | `8192` | Groups a worker keeps to itself before handing them on to the common table, which bounds what workers hold between them when a query has many groups. |
| `beakgraph.scan.parallel.threshold` | `65536` | Minimum index position range for a scan-shaped first pattern (`?s ?p ?o`, or `?s <p> ?o`) to run as a chunked PARALLEL scan on the shared worker pool. `0` (or negative) disables parallel scanning. Chunks stop on query timeout/cancel and on early close (LIMIT), and a scan whose consumer is dropped without closing it is stopped once the iterator is garbage-collected. Only a top-level execution parallelizes: a pattern re-executed per outer row (inside `OPTIONAL`, `EXISTS`, `GRAPH ?g`) runs sequentially, and a store read through an HTTP channel is never chunked (every read is serialized behind the channel's lock). It is also the number of rows after which a walk over the named graphs (`GRAPH ?g`) hands the graphs it has left to parallel workers, and the number of positions from which one graph's scan is divided among the workers of a group (`beakgraph.group.fastpath`), for which a predicate's scan counts its rows; `0` keeps a group on one thread too. |
| `beakgraph.scan.parallel.minchunk` | `16384` | Smallest chunk (index positions) a parallel scan is split into. Lower it only to force multi-chunk scans on small stores (tests). |
| `jena.rdfarray` | unset: off | `true` turns rdf-array on, `false` off (see `-rdfarray`), for every parser and writer made from then on. It is the Jena fork's switch, `org.apache.jena.system.RDFArray`, which the fork alone leaves on; unset, BeakGraph turns it off when Jena starts (`InitBeakGraph`). A program that embeds BeakGraph can also call `SeqTerms.setEnabled(true)`. |
| `beakgraph.jsonld.remote` | `false` | What `-jsonLdRemote` sets: allow JSON-LD `@context` references to be fetched over http(s) (30 s timeout). |
| `beakgraph.parser.chunk` | Jena default (100000) | Quads per chunk the RDF parser thread hands to the ingest. |
| `beakgraph.parser.queue` | Jena default (10) | Chunks the parser thread may run ahead of the ingest; with the chunk size this bounds the parsed-but-not-ingested quads held in RAM. |
| `beakgraph.publish.attempts` | `5` | Writers and `-export`: attempts to move a finished build over its destination before the build is kept as `<dest>.new` (on Windows a reader that has the destination memory-mapped refuses the move, and usually lets go within seconds). |
| `beakgraph.publish.backoff.millis` | `500` | ... and the pause between those attempts. |
| `beakgraph.features.maxRasterPixels` | `4000000` | `-features`: the most pixels one geometry is rasterized into. A larger geometry is drawn at a uniform scale, which the pixel-derived features undo, so a whole-slide annotation cannot exhaust the heap. |
| `beakgraph.hilbert.maxWalkCells` | `16777216` | The most Hilbert cells the cell-enumerating viewer helpers of `com.ebremer.halcyon.hilbert.HilbertSpace` visit before refusing the call; they are meant for tile-sized covers. Queries and writers do not use them. |
| `beakgraph.fcd.maxFragmentBytes` | `268435456` | Largest decoded size accepted for one compressed dictionary fragment (one RDF term); a header claiming more is treated as corruption before any allocation. |
| `beakgraph.pool.perKey` | `8` | Endpoint reader pool: readers a single store can have in use at once - one is held for the whole of a query's result streaming, so this is the number of concurrent queries per `.h5`. Readers are thread-safe; the cap bounds memory (each instance carries its own caches), not correctness. |
| `beakgraph.pool.maxTotal` | `256` | Endpoint reader pool: readers across all stores. |
| `beakgraph.pool.maxWait.seconds` | `5` | Endpoint reader pool: how long a query waits for a free reader before the endpoint answers `503` with `Retry-After`. |
| `beakgraph.http.output.buffer` | `65536` | Endpoint: bytes of the buffer a response is gathered in before it is sent. A response that fits is sent whole, with its length; a larger one is on the wire once this much of it is written, so a failure later than that ends in an aborted transfer where an earlier one is answered with a status code. 64 KiB is the largest buffer the server's pool keeps: a larger value is allocated and cleared for every response (Fuseki's own 5 MiB cost each request about 0.7 ms). Never taken under 16384. |
| `beakgraph.http.readahead` | `8` | Remote reads (`HTTPSeekableByteChannel`): blocks (128 KiB each) fetched in one range request once two consecutive cache misses show a sequential scan; `0` fetches one block per request. Scattered reads always fetch single blocks. |
| `beakgraph.http.retry.base.ms` | `250` | Remote reads: the first pause before a request that failed transiently (an I/O error, HTTP 429 or 5xx, a truncated body) is retried, doubled for each further attempt up to 5 s; a request is tried 5 times, and a server's `Retry-After` is honoured up to 30 s. |
| `beakgraph.zarr.cache.block` | `131072` | A Zarr store that is not memory-mapped (over HTTP, or in another Falcon `Store`): bytes fetched at a time, aligned to this. |
| `beakgraph.zarr.cache.blocks` | `256` | ... and the blocks kept of ALL the store's arrays together, the one read longest ago dropped first: at most block x blocks bytes (32 MiB) for each such store that is open. A pooled reader holds its own. |
| `beakgraph.zarr.chunk.max` | `1073741824` | Writing Zarr: an array of up to this many bytes is one chunk, a longer one the fewest equal chunks of at most this (SPECIFICATIONS.md §3a, item 3). Under 2 GiB. |
| `beakgraph.query.timeout.seconds` | `30` | What `-timeout` sets: the per-query wall-clock limit of the endpoint, read anew for each query, so an application that embeds the endpoint can change it at run time; `0` or negative disables it. |
| `beakgraph.query.construct.max.triples` | `1000000` | Largest CONSTRUCT / DESCRIBE result served as JSON-LD or RDF/XML, formats that must be held in memory before serialization; a larger result is answered `413` with a hint to request `text/turtle` or `application/n-triples`, which are streamed without limit. `0` disables the cap. |
| `beakgraph.result.cache.mb` | a sixteenth of the heap | Room for the endpoint's result cache: a store is read-only, so a query asked again of the same open store is answered with the bytes its first run sent, without running it. Kept per open store, query as parsed (comments and spacing don't matter), resolution base and response format; least used first out. Never kept: answers cut short (time limit, error, client gone), and queries whose answer can change between runs (`NOW()`, `RAND()`, `UUID()`, `STRUUID()`, `BNODE()`, their `afn:` forms) or that call `SERVICE`. Each response's `X-BeakGraph-Cache` header says `hit`, `miss` or `bypass` (never kept). `0` turns the cache off. |
| `beakgraph.result.cache.entry.mb` | an eighth of the cache | Largest single answer the result cache keeps. |
| `beakgraph.pool.idle.seconds` | `300` | Endpoint reader pool: idle time before an unused reader is closed and its file mapping released. |
| `beakgraph.lws.refresh.seconds` | `30` | Directory mode (`-endpoint <dir>`): how often the served directory is re-scanned for added, removed or replaced files. The cached `beakgraph.ttl.gz` metadata is validated against the directory at start-up and rewritten after every change. `0` disables the periodic scan; a request for a path that exists on disk but is not yet listed still triggers an immediate re-scan (once per new file). |
| `beakgraph.export.fastpath` | `true` | `-export NT`/`NQ` streams straight off the GSPO index with per-id text memoization (byte-identical output to the generic writer). `false` falls back to the generic StreamRDF writer. |
| `beakgraph.export.textcache` | `262144` | Object-text memo entries for the index export (cleared wholesale when full). |
| `beakgraph.log.dir` | `logs` | Directory of the rolling `beakgraph.log` the shaded jar's log4j configuration writes (50 MB per file, ten kept, gzip-rotated). |
| `io.airlift.compress.v3.disable-native` | `false` | Zstd codec selection (aircompressor): `true` skips the bundled native libzstd (Linux, macOS) and uses the pure-Java port everywhere, so stores built on different platforms are byte-identical. Reading is unaffected either way. |

JMH benchmarks for the read path live in `benchmarks/` (see its README) - use
them to validate any tuning against your own store shape.

### Replacing a store while it is being served

Pooled readers compare the file's identity (file key, size, modification time) with what they
opened on every borrow, so a store replaced on disk is reopened on the next query without a
restart. On Linux and macOS the usual atomic `mv store.new.h5 store.h5` is enough. On Windows a
move over a memory-mapped file is refused (access denied) while a reader maps it, but renaming the
mapped file away is allowed: `move store.h5 store.old.h5` then `move store.new.h5 store.h5`. Readers
still mapping the old file are discarded on their next borrow or after `beakgraph.pool.idle.seconds`;
`store.old.h5` may be deleted at any point (Windows lets the delete proceed and removes the file once
the last reader closes).

A Zarr store is replaced the same way, as a directory: `mv store.zarr store.old.zarr && mv
store.new.zarr store.zarr`. A reader maps every file of a store when it opens it, so one that was
open goes on reading the old store whole, and is discarded on its next borrow (the pool compares the
identity of the store's root `zarr.json`). On Windows the directory of a store that a reader has open
cannot be renamed: stop or drain the readers first.

## 9. Output guarantees

* One format, one reader stack, for every method and for all three container
  forms - an HDF5 file, a Zarr directory and a Zarr ZIP archive hold the same
  arrays, byte for byte (§4a) - in format version 6, or 7 with `-rdfarray true`: the id sequences are
  block-structured (SPECIFICATIONS.md §5.1a), and v7 adds RDF-array sequences
  (`sequenceStarts` / `sequenceElements`, branch `rdfarray`). v4 added the optional `langDirs`
  dataset for RDF 1.2 base-direction literals (`"x"@en--ltr`), v5 the optional
  `tripleTerms` component store for RDF 1.2 triple terms (`<<( s p o )>>`); a
  store holding neither feature has neither dataset. v3-v5 stores remain fully
  readable, while newer stores are rejected by older builds with an "Upgrade
  BeakGraph" error (see "Format versions" below).
* Methods 0/2/3 produce **byte-identical** stores for the same single source on
  the same platform (one format, one HDF5 write sequence; the parity tests
  compare the files byte for byte - the only platform-dependent bytes are zstd
  frames, which the native and pure-Java codecs may encode differently; pass
  `-Dio.airlift.compress.v3.disable-native=true` to build with the Java codec
  on every platform when bytes must match across machines, SPECIFICATIONS.md
  §5.4), and
  structurally identical stores (same datasets, sizes, attributes) for merges
  and for VoID-enabled builds, where blank-node labels differ; methods 1/4/5
  produce **isomorphic** stores (blank-node labels are rank-derived rather than
  relabelled).
* See `SPECIFICATIONS.md` (repo root) for the precise on-disk format — enough
  to re-create BeakGraph stores without this source tree — and the architecture
  overview (`docs/architecture/`, the "Architecture" section of
  https://ebremer.github.io/BeakGraph/) for the design, one topic per page.

## Format versions

Every store records its on-disk format version (`formatVersion` on the `.BG` group; files written
before versioning count as v1). `-verify` prints it on each verdict line (`OK    path  (format v7)`),
which is how to find stores that predate a change and must be rebuilt from source. A newer version
than the running build supports is refused at open.

| Version | BeakGraph | What changed | Rebuild needed when |
|---|---|---|---|
| v1, v2 | ≤ 0.16 | first versioned layouts | the rank/select directory is incompatible: reads fall back to a linear `select1` scan (slow, correct) |
| v3 | 0.17.0 | corrected rank/select directory, wider superblock entries | never for correctness; rebuild for speed |
| v4 | 0.18.0 | `langDirs` for `rdf:dirLangString`; composite (`cdt:`) literals ordered lexically | the source contained base-direction literals (a v3 store holds them as plain `"x"@en`) or `cdt:` literals (a pre-v4 store holding them is refused at open) |
| v5 | 0.18.0 | RDF 1.2 triple terms (`tripleTerms` component store) | the source contained triple terms (a pre-v5 build could not store them) |
| v6 | 0.19.0 | id sequences stored in blocks, each with its own width, with an in-memory directory (SPECIFICATIONS.md §5.1a) | never for correctness: v3-v5 stores read as before; rebuild for the smaller indexes. A v6 store is refused by earlier builds |
| v7 | branch `rdfarray` | RDF-array sequences and empty slots (`sequenceStarts` / `sequenceElements`, SPECIFICATIONS.md §7.6b); written by every engine | never: v3-v6 stores read as before. A v7 store is refused by earlier builds |

With rdf-array off, the default, every engine stamps its store v6: it then holds no sequence, so it
has v6's shape, and builds before v7 open it. With `-rdfarray true` it stamps v7, or v8 with
`-arrays-only`.

Not every reason to rebuild is a format change, and `-verify` cannot show these: a store built with
`-spatial` by 0.19.0 or earlier can hold pyramid levels (`hal:asWKT{s}`) with fractional vertices
where a geometry needed repair - rebuild it for a consumer that reads integer coordinates only
(CHANGELOG.md, 0.20.0); and a store built before the spatial-index redesign carries corner-based
index entries that current readers ignore, so its spatial queries need a rebuild (README.md,
"Limitations").
