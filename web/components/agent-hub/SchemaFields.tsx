type Field = {
  type: string;
  const?: string | boolean;
  enum?: string[];
  minLength?: number;
  maxLength?: number;
  minimum?: number;
  maximum?: number;
  minItems?: number;
  maxItems?: number;
};

function bounds(min?: number, max?: number) {
  if (min !== undefined && max !== undefined) return min === max ? "= " + min : min + "–" + max;
  return min !== undefined ? "≥ " + min : max !== undefined ? "≤ " + max : "";
}

function constraint(field: Field) {
  if (field.const !== undefined) {
    const value = Array.from(JSON.stringify(field.const));
    return "= " + (value.length > 40 ? value.slice(0,40).join("") + "…" : value.join(""));
  }
  if (field.enum) return field.enum.length + " allowed values";
  if (field.type === "string") {
    const length = bounds(field.minLength,field.maxLength);
    return length ? "text · " + length + " chars" : "text";
  }
  if (field.type === "array") return "array · " + bounds(field.minItems,field.maxItems) + " items";
  const limit = bounds(field.minimum,field.maximum);
  return limit ? field.type + " · " + limit : field.type;
}

// Editor and report both validate the schema before rendering this preview.
// Leave the complete original text available for nested rules and long values.
export function SchemaFields({ answer, report = false }: { answer: string; report?: boolean }) {
  const schema: { properties:Record<string,Field>; required:string[] } = JSON.parse(answer);
  const fields = Object.entries(schema.properties);
  return <>
    <dl className="studio-field-rules" aria-label="Field constraints">
      {fields.slice(0,6).map(([name,field]) => <div key={name}>
        <dt><code>{name}</code>{!schema.required.includes(name) && <small> (optional)</small>}</dt>
        <dd>{constraint(field)}</dd>
      </div>)}
    </dl>
    {fields.length > 6 && <small>+{fields.length-6} more fields</small>}
    {report && <details className="studio-schema">
      <summary>View JSON Schema · <span lang="zh-CN">展开完整规则</span></summary>
      <pre>{answer}</pre>
    </details>}
  </>;
}
