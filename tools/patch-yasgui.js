// Patches the bundled YASGUI 2.0.12 (src/main/resources/META-INF/sparql/yasgui.min.js), the endpoint's web
// page at /sparql/, for rdf-array, in two ways.
//
// The results viewer shows sequence terms: {"type": "seq", "value": [...]} in SPARQL JSON results, with
// {"type": "undef"} for an empty slot. Unpatched, the viewer's {{var}} substitution called .replace on a
// sequence's list, threw, and left the results pane empty.
//
// The editor's syntax checker accepts SPARQL-array (yasqe-array-grammar.js): UNNEST, gaps and empty slots in
// sequence patterns, expr[i] and the slices, SEQ, SEQLEN, isSEQ and IN over a sequence. Unpatched, it marked
// each of them as a syntax error, though the endpoint ran the query. Its grammar is otherwise still
// SPARQL 1.1: SPARQL 1.2's triple terms and ARQ's extensions (FOLD and UNFOLD among them) are still marked.
//
// Spellings (rdf-array.md, "SPARQL results"):
// - The table, and its search and sort, use the Turtle spelling, as Jena's TSV writer does: ( 1 undef 3 ).
//   A number or boolean is bare only when its lexical form reads back as the same datatype (Jena's
//   NodeFormatterTTL rules), so "5"^^xsd:decimal stays long rather than showing as the integer 5. Strings
//   are escaped as Jena's EscapeStr.stringEsc escapes them.
// - The CSV download uses the CSV spelling of the endpoint's text/csv (Jena's RowSetWriterCSV, as
//   rdf-tests-contrib's results/sequences.csv has it): ("1" "2" "3"), (http://example/a (...)), (), with a
//   literal as its quoted lexical form and a slot as undef.
//
// The bundle in the repository is already patched. To change the patch, run it again on the unpatched
// bundle (git show 6358ad2^:src/main/resources/META-INF/sparql/yasgui.min.js); after replacing yasgui.min.js
// with a fresh copy, run it on that. Every edit must find its text exactly once, and the grammar must be the
// stock one, so a second run, or a YASGUI whose code moved, stops with an error and leaves the file unchanged:
//   node tools/patch-yasgui.js src/main/resources/META-INF/sparql/yasgui.min.js
// The edits shift columns on the bundle's long lines, so yasgui.min.js.map is slightly off after them. The
// map is only used for debugging.
const fs = require("fs");
const { patchGrammar } = require("./yasqe-array-grammar.js");
const path = process.argv[2];
let s = fs.readFileSync(path, "utf8");

// The code below is inserted into the bundle verbatim (String.raw: no escapes are processed here).

// A string's quoted spelling, escaped as Jena's EscapeStr.stringEsc does.
const QUOTE = String.raw`function q(s){return'"'+s.replace(/[\\"\n\t\r\f\uFFFD]/g,function(c){return{"\\":"\\\\",'"':'\\"',"\n":"\\n","\t":"\\t","\r":"\\r","\f":"\\f","\uFFFD":"\\uFFFD"}[c]})+'"'}`;

// A term in its Turtle spelling.
const TEXT = String.raw`function bgSeqText(e){` + QUOTE + String.raw`var x="http://www.w3.org/2001/XMLSchema#",d=e.datatype,v=e.value;`
    + String.raw`return"seq"==e.type?(v.length?"( "+v.map(bgSeqText).join(" ")+" )":"()")`
    + String.raw`:"undef"==e.type?"undef"`
    + String.raw`:"triple"==e.type?"<<( "+[v.subject,v.predicate,v.object].map(bgSeqText).join(" ")+" )>>"`
    + String.raw`:"uri"==e.type?"<"+v+">"`
    + String.raw`:"bnode"==e.type?"_:"+v`
    + String.raw`:"string"!=typeof v?String(v)`
    + String.raw`:e["xml:lang"]?q(v)+"@"+e["xml:lang"]`
    + String.raw`:d==x+"integer"&&/^[+-]?[0-9]+$/.test(v)||d==x+"decimal"&&/^[+-]?[0-9]*\.[0-9]+$/.test(v)`
    + String.raw`||d==x+"double"&&/^[+-]?([0-9]+\.[0-9]*|\.[0-9]+|[0-9]+)[eE][+-]?[0-9]+$/.test(v)||d==x+"boolean"&&/^(true|false)$/.test(v)?v`
    + String.raw`:d&&d!=x+"string"?q(v)+"^^<"+d+">"`
    + String.raw`:q(v)}`;

// A sequence cell in its CSV spelling (before the CSV quoting every cell gets).
const CSV = String.raw`function bgSeqCsv(e){` + QUOTE + TEXT + String.raw`var v=e.value;`
    + String.raw`return"seq"==e.type?"("+v.map(bgSeqCsv).join(" ")+")"`
    + String.raw`:"undef"==e.type?"undef"`
    + String.raw`:"uri"==e.type?v`
    + String.raw`:"bnode"==e.type?"_:"+v`
    + String.raw`:"triple"==e.type?bgSeqText(e)`
    + String.raw`:"string"!=typeof v?String(v)`
    + String.raw`:q(v)}`;

const call = (fn, arg) => "(" + fn + ")(" + arg + ")";

const edits = [
    // 1. The parser's {{var}} substitution called .replace on every non-IRI value: a sequence's value is a
    //    list, so it threw and the results pane stayed empty.
    ['"uri"!==e[t].type&&(e[t].value=e[t].value.replace(',
     '"uri"!==e[t].type&&"string"==typeof e[t].value&&(e[t].value=e[t].value.replace('],
    // 2. The table cell: a sequence in its Turtle spelling, its IRIs as links like any other, nested sequences inside.
    ['{key:"getCellContent",value:function(e,t){var r;return r="uri"==e.type?',
     '{key:"formatSeq",value:function(e,t){var r=this;return"seq"==e.type?(e.value.length?"( "+e.value.map((function(e){return r.formatSeq(e,t)})).join(" ")+" )":"()")'
        + ':"uri"==e.type?r.getUriLinkFromBinding(e,t):(0,bt.A)(' + call(TEXT, "e") + ')}},'
        + '{key:"getCellContent",value:function(e,t){var r;return r="seq"==e.type?"<span class=\'nonIri\'>".concat(ht(this.formatSeq(e,t)),"</span>"):"uri"==e.type?'],
    // 3. The table's sort and search text.
    ['t.getCellContent(e,r):ht(e.value)}',
     't.getCellContent(e,r):ht("seq"==e.type?(0,bt.A)(' + call(TEXT, "e") + '):e.value)}'],
    // 4. The CSV download.
    ['return(0,T.A)(e,(function(e){return e.value}))',
     'return(0,T.A)(e,(function(e){return"seq"==e.type?' + call(CSV, "e") + ':e.value}))'],
];

for (const [from, to] of edits) {
    const n = s.split(from).length - 1;
    if (n !== 1) { console.error("expected one occurrence, found " + n + ": " + from); process.exit(1); }
    s = s.replace(from, () => to);
}
try {
    s = patchGrammar(s);
} catch (e) {
    console.error(e.message);
    process.exit(1);
}
fs.writeFileSync(path, s);
console.log("patched " + edits.length + " places and the editor's grammar in " + path);
