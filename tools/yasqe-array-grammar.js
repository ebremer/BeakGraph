// SPARQL-array for the syntax checker of the bundled YASQE, the query editor of the endpoint's /sparql/ page.
// Used by patch-yasgui.js.
//
// YASQE checks a query with a table-driven LL(1) parser. Its grammar module holds
//   table[nonterminal][token] = the right-hand side to expand, for SPARQL 1.1,
//   a regular expression for the keywords and one for the punctuation.
// The table was generated from a Prolog grammar that the bundle does not carry. So this file reads the
// productions back out of the table, adds rdf-array's, and builds the table again:
//   1. the productions are every distinct right-hand side of a nonterminal's row;
//   2. building the LL(1) table from them unchanged must give the bundle's table back, cell for cell
//      (it does for YASGUI 2.0.12), which shows that step 3 computes what the generator computed;
//   3. the SPARQL-array productions are added (ARRAY below) and the table is built again. A cell that two
//      productions claim is an error: the grammar must stay LL(1).
//
// The syntax is docs/array-syntax.md section 1.1 of github.com/rdf-array/rdf-array, with the empty slot of its
// rdf-undef branch (rdf-undef.md section 2), as jena-arq's Grammar/main.jj has it on the fork:
//   UNNEST(expr AS ?x AT ?i)            ( ?a ... ?b ), ( ?h ...?rest ), ( 1 undef 3 )
//   expr[i], expr[m...n], [m...], [...n]    SEQ(...), SEQ(1, undef, 3), SEQLEN(expr), isSEQ(expr)
//   ?x IN ?seq, ?x NOT IN SEQ(...)[2]
// A named gap, ...?rest, is one token, GAPVAR, as it is to Jena: "..." with a variable right after it. So
// ?s[1...?n] is an error here as it is at the endpoint, and ?s[1 ... ?n] is the slice. The tokenizer's
// terminals are in its code, not in the grammar module, so GAPVAR is one more edit, before VAR1.
"use strict";

const OPEN = "e.exports={table:";
const KEYWORDS = ",keywords:";
const PUNCT = ",punct:";
const CLOSE = ',startSymbol:"sparql11",acceptEmpty:!0}';
// The bundle's text where VAR1's pattern starts ("^\\?" there) and where it ends; between them is VARNAME.
const VAR1_OPEN = String.raw`{name:"VAR1",regex:new RegExp("^\\?`;
const VAR1_CLOSE = '"),style:"atom"}';
const GAPVAR_OPEN = String.raw`{name:"GAPVAR",regex:new RegExp("^\\.\\.\\.[?$]`;

// ---- The productions SPARQL-array adds or changes. A name not defined here or in the table is a token.

const NEW_KEYWORDS = ["UNNEST", "SEQLEN", "SEQ", "ISSEQ", "AT"];   // SEQLEN before SEQ: the first match wins
const NEW_PUNCT = "\\.\\.\\.";                                      // before "\.", for the same reason

const ARRAY = {
    // Appended to the alternatives a nonterminal has.
    add: {
        graphPatternNotTriples: [["unnest"]],
        builtInCall: [["SEQ", "seqArgList"], ["SEQLEN", "(", "expression", ")"], ["ISSEQ", "(", "expression", ")"]],
    },
    // New nonterminals, and stock ones whose alternatives are replaced.
    set: {
        unnest: [["UNNEST", "(", "expression", "AS", "var", "?[AT,var]", ")"]],
        "?[AT,var]": [["[AT,var]"], []],
        "[AT,var]": [["AT", "var"]],

        // SEQ's arguments: an argument may be an empty slot.
        seqArgList: [["NIL"], ["(", "seqArg", "*[,,seqArg]", ")"]],
        seqArg: [["expression"], ["UNDEF"]],
        "*[,,seqArg]": [["[,,seqArg]", "*[,,seqArg]"], []],
        "[,,seqArg]": [[",", "seqArg"]],

        // expr[i] and the slices, after any primary expression and repeated: ?rows[1][2...3].
        unaryExpression: [["!", "primaryExpression", "*seqIndex"], ["+", "primaryExpression", "*seqIndex"],
            ["-", "primaryExpression", "*seqIndex"], ["primaryExpression", "*seqIndex"]],
        "*seqIndex": [["[", "seqIndex", "]", "*seqIndex"], []],
        seqIndex: [["...", "expression"], ["expression", "?[...,?expression]"]],   // not [...]
        "?[...,?expression]": [["[...,?expression]"], []],
        "[...,?expression]": [["...", "?expression"]],
        "?expression": [["expression"], []],

        // IN and NOT IN take a sequence too: a variable or SEQ(...), indexed or not. The two stock names stay.
        "[IN,expressionList]": [["IN", "or([expressionList,seqRef])"]],
        "[NOT,IN,expressionList]": [["NOT", "IN", "or([expressionList,seqRef])"]],
        "or([expressionList,seqRef])": [["expressionList"], ["seqRef"]],
        seqRef: [["var", "*[[,expression,]]"], ["SEQ", "seqArgList", "*[[,expression,]]"]],
        "*[[,expression,]]": [["[[,expression,]]", "*[[,expression,]]"], []],
        "[[,expression,]]": [["[", "expression", "]"]],

        // A sequence in a pattern: members, empty slots and gaps. In a template or in data: no gaps.
        collectionPath: [["(", "+seqMemberPath", ")"]],
        "+seqMemberPath": [["seqMemberPath", "*seqMemberPath"]],
        "*seqMemberPath": [["seqMemberPath", "*seqMemberPath"], []],
        seqMemberPath: [["graphNodePath"], ["UNDEF"], ["..."], ["GAPVAR"]],
        collection: [["(", "+seqMember", ")"]],
        "+seqMember": [["seqMember", "*seqMember"]],
        "*seqMember": [["seqMember", "*seqMember"], []],
        seqMember: [["graphNode"], ["UNDEF"]],
    },
    // The stock grammar's start symbol, and the tokens the productions above use that the stock table lacks.
    start: "sparql11",
    tokens: ["UNNEST", "AT", "SEQ", "SEQLEN", "ISSEQ", "...", "GAPVAR"],
};

// ---- The table as the bundle writes it: {name:{TOKEN:["a","b"],"(":[]},...}

function readTable(text) {
    let i = 0;
    const fail = (what) => { throw new Error("grammar table: expected " + what + " at offset " + i); };
    const take = (c) => { if (text[i] !== c) fail("'" + c + "'"); i++; };
    const string = () => {
        const m = /"(?:[^"\\]|\\.)*"/y;
        m.lastIndex = i;
        const found = m.exec(text);
        if (!found) fail("a string");
        i = m.lastIndex;
        return JSON.parse(found[0]);
    };
    const key = () => {
        if (text[i] === '"') return string();
        const m = /[A-Za-z_$][A-Za-z0-9_$]*/y;
        m.lastIndex = i;
        const found = m.exec(text);
        if (!found) fail("a key");
        i = m.lastIndex;
        return found[0];
    };
    const list = (open, close, item) => {
        const items = [];
        take(open);
        while (text[i] !== close) {
            if (items.length) take(",");
            items.push(item());
        }
        take(close);
        return items;
    };
    const entry = (value) => () => { const k = key(); take(":"); return [k, value()]; };
    const table = new Map(list("{", "}", entry(() => new Map(list("{", "}", entry(() => list("[", "]", string)))))));
    if (i !== text.length) fail("the end of the table");
    return table;
}

function writeTable(table) {
    const key = (k) => /^[A-Za-z_$][A-Za-z0-9_$]*$/.test(k) ? k : JSON.stringify(k);
    const row = (cells) => "{" + [...cells].map(([token, rhs]) => key(token) + ":" + JSON.stringify(rhs)).join(",") + "}";
    return "{" + [...table].map(([name, cells]) => key(name) + ":" + row(cells)).join(",") + "}";
}

// ---- Productions out of a table, and a table out of productions.

function productionsOf(table) {
    const productions = new Map();
    for (const [name, cells] of table) {
        const seen = new Map();
        for (const rhs of cells.values()) seen.set(JSON.stringify(rhs), rhs);
        productions.set(name, [...seen.values()]);
    }
    return productions;
}

// The LL(1) table of a grammar: a production goes into the cells of the tokens that can start it, and, when
// it can derive nothing, of the tokens that can follow its nonterminal. The end of the query, "$", is an
// ordinary token that the start symbol's production ends with.
function ll1(productions) {
    const isNonterminal = (symbol) => productions.has(symbol);
    const nullable = new Set();
    const first = new Map(), follow = new Map();
    for (const name of productions.keys()) { first.set(name, new Set()); follow.set(name, new Set()); }
    const firstOf = (rhs, from) => {
        const tokens = new Set();
        for (let k = from; k < rhs.length; k++) {
            if (!isNonterminal(rhs[k])) { tokens.add(rhs[k]); return { tokens, empty: false }; }
            for (const token of first.get(rhs[k])) tokens.add(token);
            if (!nullable.has(rhs[k])) return { tokens, empty: false };
        }
        return { tokens, empty: true };
    };
    for (let changed = true; changed;) {
        changed = false;
        for (const [name, alternatives] of productions) for (const rhs of alternatives) {
            const starts = firstOf(rhs, 0);
            for (const token of starts.tokens) if (!first.get(name).has(token)) { first.get(name).add(token); changed = true; }
            if (starts.empty && !nullable.has(name)) { nullable.add(name); changed = true; }
        }
    }
    for (let changed = true; changed;) {
        changed = false;
        for (const [name, alternatives] of productions) for (const rhs of alternatives) for (let k = 0; k < rhs.length; k++) {
            if (!isNonterminal(rhs[k])) continue;
            const after = firstOf(rhs, k + 1);
            const into = follow.get(rhs[k]);
            const add = (token) => { if (!into.has(token)) { into.add(token); changed = true; } };
            after.tokens.forEach(add);
            if (after.empty) follow.get(name).forEach(add);
        }
    }
    const table = new Map(), conflicts = [];
    for (const [name, alternatives] of productions) {
        const cells = new Map();
        for (const rhs of alternatives) {
            const starts = firstOf(rhs, 0);
            const tokens = new Set(starts.tokens);
            if (starts.empty) for (const token of follow.get(name)) tokens.add(token);
            for (const token of tokens) {
                if (cells.has(token) && JSON.stringify(cells.get(token)) !== JSON.stringify(rhs))
                    conflicts.push(name + " on " + token + ": " + JSON.stringify(cells.get(token)) + " or " + JSON.stringify(rhs));
                else cells.set(token, rhs);
            }
        }
        table.set(name, cells);
    }
    return { table, conflicts };
}

// Cell-for-cell differences between two tables, as text; empty when they agree.
function differences(expected, actual) {
    const found = [];
    for (const name of new Set([...expected.keys(), ...actual.keys()])) {
        const a = expected.get(name), b = actual.get(name);
        if (!a || !b) { found.push(name + ": only in the " + (a ? "bundle's" : "rebuilt") + " table"); continue; }
        for (const token of new Set([...a.keys(), ...b.keys()]))
            if (JSON.stringify(a.get(token)) !== JSON.stringify(b.get(token)))
                found.push(name + " on " + token + ": " + JSON.stringify(a.get(token)) + " in the bundle, " + JSON.stringify(b.get(token)) + " rebuilt");
    }
    return found;
}

// The nonterminals the start symbol reaches.
function reachable(productions, start) {
    const seen = new Set([start]), todo = [start];
    while (todo.length) for (const rhs of productions.get(todo.pop())) for (const symbol of rhs)
        if (productions.has(symbol) && !seen.has(symbol)) { seen.add(symbol); todo.push(symbol); }
    return seen;
}

// The stock table with the SPARQL-array productions added. Rows and cells keep the stock order; what is new
// follows what was there.
function withArraySyntax(stock) {
    const productions = productionsOf(stock);
    const mismatch = differences(stock, ll1(productions).table);
    if (mismatch.length) throw new Error("the table does not rebuild from its own productions, so it is not the LL(1) table this patch expects:\n  " + mismatch.slice(0, 10).join("\n  "));

    const stockTokens = new Set();
    for (const cells of stock.values()) for (const rhs of cells.values()) for (const symbol of rhs) if (!stock.has(symbol)) stockTokens.add(symbol);
    for (const token of ARRAY.tokens) if (stockTokens.has(token) || stock.has(token)) throw new Error("the grammar already knows " + token + ": is the bundle patched already?");

    for (const [name, alternatives] of Object.entries(ARRAY.add)) {
        if (!productions.has(name)) throw new Error("no nonterminal " + name + " to add to");
        productions.set(name, [...productions.get(name), ...alternatives]);
    }
    for (const [name, alternatives] of Object.entries(ARRAY.set)) productions.set(name, alternatives);
    for (const [name, alternatives] of [...Object.entries(ARRAY.add), ...Object.entries(ARRAY.set)])
        for (const rhs of alternatives) for (const symbol of rhs)
            if (!productions.has(symbol) && !stockTokens.has(symbol) && !ARRAY.tokens.includes(symbol))
                throw new Error(name + " uses " + symbol + ", which is neither a nonterminal nor a token");

    const live = reachable(productions, ARRAY.start);
    for (const name of [...productions.keys()]) if (!live.has(name)) productions.delete(name);

    const built = ll1(productions);
    if (built.conflicts.length) throw new Error("the grammar is no longer LL(1):\n  " + built.conflicts.join("\n  "));

    const table = new Map();
    for (const [name, cells] of built.table) {
        const ordered = new Map();
        if (stock.has(name)) for (const token of stock.get(name).keys()) if (cells.has(token)) ordered.set(token, cells.get(token));
        for (const [token, rhs] of cells) if (!ordered.has(token)) ordered.set(token, rhs);
        table.set(name, ordered);
    }
    return table;
}

// The bundle with its grammar module rewritten. Throws, changing nothing, when the module is not the stock one.
function patchGrammar(bundle) {
    const once = (text) => { if (bundle.split(text).length !== 2) throw new Error("expected one occurrence of " + text); return bundle.indexOf(text); };
    const from = once(OPEN) + OPEN.length, to = once(CLOSE);
    const keywordsAt = bundle.indexOf(KEYWORDS, from), punctAt = bundle.indexOf(PUNCT, keywordsAt);
    if (keywordsAt < 0 || punctAt < 0 || punctAt > to) throw new Error("the grammar module's keywords and punct were not found");
    const tableText = bundle.slice(from, keywordsAt);
    const keywords = bundle.slice(keywordsAt + KEYWORDS.length, punctAt), punct = bundle.slice(punctAt + PUNCT.length, to);

    const stock = readTable(tableText);
    if (writeTable(stock) !== tableText) throw new Error("the grammar table does not read back as it is written");
    const table = withArraySyntax(stock);

    // Both expressions take the first alternative that matches, so a longer spelling goes before its prefix.
    const lastKeyword = "|STR)/i", firstDot = "|\\.|";
    if (!keywords.endsWith(lastKeyword) || punct.split(firstDot).length !== 2) throw new Error("the keywords or the punctuation are not the stock ones");
    const newKeywords = keywords.slice(0, -lastKeyword.length) + "|" + NEW_KEYWORDS.join("|") + lastKeyword;
    const newPunct = punct.replace(firstDot, () => "|" + NEW_PUNCT + firstDot);

    // The tokenizer tries its terminals in order, before the keywords and the punctuation.
    const var1 = once(VAR1_OPEN), var1End = bundle.indexOf(VAR1_CLOSE, var1);
    if (var1End < 0 || var1 > from) throw new Error("the tokenizer's VAR1 terminal was not found before the grammar module");
    const gapVar = GAPVAR_OPEN + bundle.slice(var1 + VAR1_OPEN.length, var1End) + VAR1_CLOSE + ",";

    return bundle.slice(0, var1) + gapVar + bundle.slice(var1, from)
        + writeTable(table) + KEYWORDS + newKeywords + PUNCT + newPunct + bundle.slice(to);
}

module.exports = { patchGrammar, readTable, writeTable, productionsOf, ll1, differences, withArraySyntax, ARRAY };
