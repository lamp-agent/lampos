/** Local preflight of creator JSON references. Never rewrite the submitted string. */
const utf8 = new TextEncoder();
type Node = Record<string, unknown>;

function requireValid(ok: unknown): asserts ok {
  if (!ok) throw new TypeError("Invalid inline grading schema");
}

function object(value: unknown): value is Node {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

const tokens = /"(?:[^"\\]|\\.)*"|[{}\[\]]|-?\d+(?:\.\d+)?(?:[Ee][+-]?\d+)?/g;

function parseAnswer(raw: string, schema: boolean): unknown {
  let parsed: unknown;
  try { parsed = JSON.parse(raw); } catch { throw new TypeError("Invalid JSON for reference answer"); }
  // JSON.parse discards duplicate names and numeric spelling. Scan only
  // syntax-checked JSON, treating each escaped string as a single token.
  const containers: (Set<string> | null)[] = [];
  for (const match of raw.matchAll(tokens)) {
    const token = match[0];
    if (token === "{" || token === "[") {
      if (containers.length === 32) throw new TypeError("Too many nested JSON containers");
      containers.push(token === "{" ? new Set() : null);
    } else if (token === "}" || token === "]") containers.pop();
    else if (token[0] === '"') {
      const value: string = JSON.parse(token);
      if (/[\uD800-\uDFFF]/u.test(value)) throw new TypeError("Invalid JSON string");
      if (/^\s*:/.test(raw.slice(match.index! + token.length))) {
        const keys = containers.at(-1);
        if (!keys || keys.has(value)) throw new TypeError("Duplicate JSON field");
        keys.add(value);
      }
    } else if (schema) requireValid(/^-?\d+$/.test(token));
  }
  return parsed;
}

export function checkJSONAnswer(raw: string) {
  // Decimal and exponent tokens may exceed Number's range. Only validate
  // the syntax and send the original string to the exact decimal grader.
  parseAnswer(raw, false);
}

function decimalKey(token: string): string {
  const [mantissa, exponent = "0"] = token.split(/[eE]/);
  const [whole, fraction = ""] = mantissa.replace(/^-/, "").split(".");
  const digits = (whole + fraction).replace(/^0+/, "");
  if (!digits) return "0";
  const significant = digits.replace(/0+$/, "");
  const scale = BigInt(exponent) + BigInt(digits.length - significant.length - fraction.length);
  return (token.startsWith("-") ? "-" : "") + significant + "e" + scale;
}

/** Compare exact arguments without rewriting the submitted JSON or expanding exponents. */
export function toolArgumentKey(raw: string): string {
  if (!object(parseAnswer(raw, false))) throw new TypeError("Replay arguments must encode a JSON object");
  // Prefix every string and number before parsing so distinct types stay distinct.
  const tagged = raw.replace(tokens, token => {
    if (token.startsWith('"')) return '"s' + token.slice(1);
    if (/^[-0-9]/.test(token)) return '"n' + decimalKey(token) + '"';
    return token;
  });
  return JSON.stringify(JSON.parse(tagged), (_, value) => object(value)
    ? Object.fromEntries(Object.keys(value).sort().map(key => [key, value[key]]))
    : value);
}

function fields(node: Node, allowed: string[]) {
  requireValid(Object.keys(node).every(k => k === "type" || allowed.includes(k)));
}

function bounds(node: Node, low: string, high: string, floor: number, ceiling: number): [number, number] {
  const start = Object.hasOwn(node, low) ? node[low] : floor;
  const end = Object.hasOwn(node, high) ? node[high] : ceiling;
  requireValid(typeof start === "number" && typeof end === "number" && Number.isSafeInteger(start) &&
    Number.isSafeInteger(end) && floor <= start && start <= end && end <= ceiling);
  return [start, end];
}

function checkString(node: Node) {
  fields(node, ["minLength", "maxLength", "const", "enum"]);
  const [min, max] = bounds(node, "minLength", "maxLength", 0, 4096);
  requireValid(!(Object.hasOwn(node, "enum") && Object.hasOwn(node, "const")));
  const values = Object.hasOwn(node, "const") ? [node.const] : node.enum;
  if (values === undefined) return;
  requireValid(Array.isArray(values) && values.length >= 1 && values.length <= 32);
  for (const value of values) {
    requireValid(typeof value === "string");
    const length = [...value].length;
    requireValid(min <= length && length <= max);
  }
  requireValid(new Set(values).size === values.length);
}

export function checkSchema(raw: string) {
  const root = parseAnswer(raw, true);
  requireValid(object(root) && root.type === "object");
  let count = 0;
  function visit(node: unknown, depth: number): void {
    requireValid(object(node) && depth <= 5 && ++count <= 64 && Object.hasOwn(node, "type"));
    switch (node.type) {
      case "object": {
        fields(node, ["properties", "required", "additionalProperties"]);
        const { properties, required } = node;
        requireValid(node.additionalProperties === false && object(properties) && Array.isArray(required));
        const entries = Object.entries(properties);
        requireValid(entries.length >= 1 && entries.length <= 32 && required.length >= 1 &&
          required.length <= entries.length && new Set(required).size === required.length &&
          required.every(key => typeof key === "string" && Object.hasOwn(properties, key)));
        for (const [name, child] of entries) {
          requireValid(name.length > 0 && !/^\p{White_Space}|\p{White_Space}$|\0/u.test(name) && utf8.encode(name).length <= 80);
          visit(child, depth + 1);
        }
        break;
      }
      case "array":
        fields(node, ["items", "minItems", "maxItems"]);
        requireValid(Object.hasOwn(node, "maxItems") && bounds(node, "minItems", "maxItems", 0, 64)[1] > 0);
        visit(node.items, depth + 1);
        break;
      case "string":
        checkString(node);
        break;
      case "boolean":
        fields(node, ["const"]);
        requireValid(!Object.hasOwn(node, "const") || typeof node.const === "boolean");
        break;
      case "integer":
      case "number":
        fields(node, ["minimum", "maximum"]);
        bounds(node, "minimum", "maximum", -1_000_000_000, 1_000_000_000);
        break;
      default:
        throw new TypeError("Unsupported grading schema type");
    }
  }
  visit(root, 1);
}
