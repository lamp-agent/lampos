// @ts-check
// Keep exact decimal identity, including large IDs and arbitrary exponents.
// Converting a JSON number to a JS number would merge distinct arguments.
/** @param {string} source */
function decimalKey(source) {
  const [digits, exponent = "0"] = source.split(/e/i);
  const [whole,fraction = ""] = digits.replace(/^-/,"").split(".");
  const coefficient = (whole + fraction).replace(/^0+/,"");
  if (!coefficient) return "0";
  const reduced = coefficient.replace(/0+$/,"");
  const power = BigInt(exponent) + BigInt(coefficient.length - reduced.length - fraction.length);
  return (source.startsWith("-") ? "-" : "") + reduced + "e" + power;
}

/** @param {string} text
 * @param {"decimal"|"literal"|"integer"} [mode] */
export function objectKey(text, mode = "decimal") {
  const key = valueKey(text,mode);
  if (!key.startsWith("{")) throw new Error();
  return key;
}

// Let the native parser check grammar, then read the original tokens so
// duplicate keys, exact numbers and malformed Unicode remain observable.
/**
 * @param {string} text
 * @param {"decimal"|"literal"|"integer"} [mode] Preserve original numbers in
 * events. Scoring schemas accept only ordinary integer literals.
 */
export function valueKey(text, mode = "literal") {
  JSON.parse(text);
  const tokens = text.match(/"(?:[^"\\]|\\.)*"|[{}[\]]|[^\s{}[\]:,"]+/gu) || [];
  let pos = 0;
  /** @param {string} token */
  function stringKey(token) {
    const decoded = JSON.parse(token);
    if (/\p{Surrogate}/u.test(decoded)) throw new Error();
    return JSON.stringify(decoded);
  }
  /** @param {number} depth @returns {string} */
  function read(depth) {
    const token = tokens[pos++];
    if (token !== "{" && token !== "[") {
      if (token.startsWith('"')) return stringKey(token);
      if (!/^[0-9-]/.test(token)) return token;
      if (mode === "integer" && !/^-?[0-9]+$/.test(token)) throw new Error();
      return mode === "decimal" ? decimalKey(token) : token;
    }
    if (depth >= 32) throw new Error();
    if (token === "[") {
      const values = [];
      while (tokens[pos] !== "]") values.push(read(depth + 1));
      pos++;
      return "[" + values.join(",") + "]";
    }
    const fields = new Map();
    while (tokens[pos] !== "}") {
      const key = stringKey(tokens[pos++]);
      if (fields.has(key)) throw new Error();
      fields.set(key,read(depth + 1));
    }
    pos++;
    return "{" + [...fields.keys()].sort().map(k => k + ":" + fields.get(k)).join(",") + "}";
  }
  return read(0);
}
