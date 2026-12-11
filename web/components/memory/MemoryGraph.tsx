import { useEffect, useMemo, useState, type KeyboardEvent } from "react";
import { agentName } from "../../lib/agents";
import { api, errorMessage } from "../../lib/gateway";
import { Icon } from "../workbench/Symbol";

interface Entity {
  id: string;
  canonical_name: string;
  entity_type: string;
  summary: string;
  agent_id?: string;
}

interface Edge {
  id: string;
  source_entity_id: string;
  target_entity_id: string;
  relation: string;
  fact: string;
  weight: number;
  valid_from: string;
  valid_to?: string;
}

interface Graph {
  entities: Entity[] | null;
  edges: Edge[] | null;
}

interface Point { x: number; y: number }
type Selection = { type: "entity" | "edge"; id: string };

const emptyGraph: Graph = { entities: [], edges: [] };
const center = { x: 320, y: 195 };
const rings = [
  { count: 7, x: 118, y: 66 },
  { count: 19, x: 192, y: 122 },
  { count: 37, x: 254, y: 160 },
];

function positionsFor(entities: Entity[], edges: Edge[]) {
  const degree = new Map<string, number>();
  for (const edge of edges) {
    for (const id of [edge.source_entity_id, edge.target_entity_id]) degree.set(id, (degree.get(id) ?? 0) + 1);
  }
  const ordered = [...entities].sort((a, b) => (degree.get(b.id) ?? 0) - (degree.get(a.id) ?? 0));
  const points = new Map<string, Point>();
  if (ordered[0]) points.set(ordered[0].id, center);
  let index = 1;
  for (const ring of rings) {
    const group = ordered.slice(index, index + ring.count);
    group.forEach((entity, i) => {
      const angle = (i / group.length) * Math.PI * 2 + (group.length <= 2 ? 0 : -Math.PI / 2);
      points.set(entity.id, { x: center.x + ring.x * Math.cos(angle), y: center.y + ring.y * Math.sin(angle) });
    });
    index += ring.count;
  }
  return points;
}

function edgePaths(edges: Edge[], points: Map<string, Point>) {
  const groups = new Map<string, Edge[]>();
  for (const edge of edges) {
    const key = [edge.source_entity_id, edge.target_entity_id].sort().join("/");
    const group = groups.get(key);
    if (group) group.push(edge);
    else groups.set(key, [edge]);
  }
  const paths = new Map<string, string>();
  for (const group of groups.values()) {
    group.forEach((edge, i) => {
      const a = points.get(edge.source_entity_id);
      const b = points.get(edge.target_entity_id);
      if (!a || !b) return;
      if (a === b) {
        const height = 28 + Math.min(i * 8, 56);
        paths.set(edge.id, `M ${a.x - 5},${a.y} C ${a.x - height},${a.y - height} ${a.x + height},${a.y - height} ${a.x + 5},${a.y}`);
        return;
      }
      const length = Math.hypot(b.x - a.x, b.y - a.y);
      const direction = edge.source_entity_id < edge.target_entity_id ? 1 : -1;
      const offset = (i - (group.length - 1) / 2) * Math.min(26, 110 / group.length) * direction;
      const x = (a.x + b.x) / 2 - ((b.y - a.y) / length) * offset;
      const y = (a.y + b.y) / 2 + ((b.x - a.x) / length) * offset;
      paths.set(edge.id, `M ${a.x},${a.y} Q ${x},${y} ${b.x},${b.y}`);
    });
  }
  return paths;
}

function onGraphKey(event: KeyboardEvent<SVGGElement>, select: () => void) {
  if (event.key === "Enter" || event.key === " ") {
    event.preventDefault();
    select();
  }
}

function entityName(entity: Entity) {
  return entity.agent_id
    ? entity.canonical_name.replace(`(${entity.agent_id})`, `(${agentName(entity.agent_id)})`)
    : entity.canonical_name;
}

function caption(value: string) {
  return value.charAt(0).toUpperCase() + value.slice(1).toLowerCase().replaceAll("_", " ");
}

function dateTime(value: string) {
  return new Date(value).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });
}

export function MemoryGraph({ revision, consolidating, onConsolidate, consolidationError }: {
  revision: number;
  consolidating: boolean;
  onConsolidate: () => void;
  consolidationError: string;
}) {
  const [query, setQuery] = useState("");
  const [graph, setGraph] = useState<Graph>(emptyGraph);
  const [loading, setLoading] = useState(true);
  const [problem, setProblem] = useState("");
  const [selection, setSelection] = useState<Selection>();
  const [retry, setRetry] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    setProblem("");
    const params = new URLSearchParams({ q: query.trim(), limit: "64" });
    const timer = window.setTimeout(() => {
      api<Graph>("/memory/graph?" + params, { signal: controller.signal }).then(result => {
        if (!controller.signal.aborted) setGraph(result);
      }).catch(err => {
        if (!controller.signal.aborted) setProblem(errorMessage(err));
      }).finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });
    }, query ? 250 : 0);
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [query, revision, retry]);

  const { entities, edges, entitiesByID, paths, positions } = useMemo(() => {
    const entities = graph.entities ?? [];
    const edges = graph.edges ?? [];
    const entitiesByID = new Map(entities.map(entity => [entity.id, entity]));
    const positions = positionsFor(entities, edges);
    return { entities, edges, entitiesByID, positions, paths: edgePaths(edges, positions) };
  }, [graph]);
  const selectedEdge = selection?.type === "edge" ? edges.find(edge => edge.id === selection.id) : undefined;
  const selectedEntity = selection?.type === "entity" ? entitiesByID.get(selection.id) : undefined;
  const inspectorEntity = selectedEntity ?? (selectedEdge ? undefined : entities[0]);
  const hasGraph = edges.length > 0;

  return (
    <section className="studio-panel memory-panel memory-graph" aria-labelledby="memory-graph-heading">
      <div className="memory-panel-heading memory-graph-heading">
        <div>
          <h2 id="memory-graph-heading">Knowledge Graph</h2>
          <p>Explore how memories relate and when each relationship was valid.</p>
        </div>
        <button className="studio-button" type="button" onClick={onConsolidate} disabled={consolidating}>
          <Icon name="refresh" size={16} /> {consolidating ? "Consolidating…" : "Run Consolidation"}
        </button>
      </div>
      <label className="studio-field memory-search">
        <span>Search graph</span>
        <div><Icon name="search" size={16} /><input type="search" value={query} onChange={event => setQuery(event.target.value)} placeholder="Find an entity or relationship" /></div>
      </label>
      {consolidationError && <p className="memory-error" role="alert">{consolidationError}</p>}
      <div aria-busy={loading}>
        {loading ? <p className="memory-empty" role="status">Loading relationships…</p> : problem ? (
          <div className="memory-empty">
            <p className="memory-error" role="alert">{problem}</p>
            <button className="studio-button" type="button" onClick={() => setRetry(value => value + 1)}>Retry graph</button>
          </div>
        ) : hasGraph ? (
          <div className="memory-graph-layout">
            <div className="memory-graph-canvas">
              <svg viewBox="0 0 640 390" role="group" aria-label="Interactive memory relationships">
                {edges.map(edge => {
                  const path = paths.get(edge.id);
                  if (!path) return null;
                  const select = () => setSelection({ type: "edge", id: edge.id });
                  return (
                    <g key={edge.id} className="memory-graph-edge" role="button" tabIndex={0}
                      aria-label={`${caption(edge.relation)}: ${edge.fact}`} aria-pressed={selectedEdge?.id === edge.id}
                      onClick={select} onKeyDown={event => onGraphKey(event, select)}>
                      <path className="memory-graph-edge-hit" d={path} />
                      <path className="memory-graph-edge-line" d={path} />
                    </g>
                  );
                })}
                {entities.map(entity => {
                  const point = positions.get(entity.id);
                  if (!point) return null;
                  const name = entityName(entity);
                  const active = inspectorEntity?.id === entity.id;
                  const endpoint = selectedEdge?.source_entity_id === entity.id || selectedEdge?.target_entity_id === entity.id;
                  const select = () => setSelection({ type: "entity", id: entity.id });
                  return (
                    <g key={entity.id} className="memory-graph-node" transform={`translate(${point.x} ${point.y})`}
                      role="button" tabIndex={0} aria-label={name} aria-pressed={active} data-endpoint={endpoint}
                      onClick={select} onKeyDown={event => onGraphKey(event, select)}>
                      <circle className="memory-graph-node-hit" r="24" />
                      <circle className="memory-graph-node-point" r={active ? 8 : 5.5} />
                      {(entities.length <= 12 || active || endpoint) && (
                        <text y="23" textAnchor="middle">{name.length > 23 ? `${name.slice(0, 22)}…` : name}</text>
                      )}
                    </g>
                  );
                })}
              </svg>
              <span className="memory-graph-count">{entities.length} entities · {edges.length} relationships</span>
            </div>
            <GraphInspector entities={entities} entity={inspectorEntity} edge={selectedEdge} edges={edges} entitiesByID={entitiesByID} onSelect={setSelection} />
          </div>
        ) : (
          <div className="memory-empty memory-graph-empty">
            <Icon name="git-branch" size={26} />
            <strong>{query.trim() ? "No matching relationships" : "No relationships yet"}</strong>
            <p>{query.trim() ? "Try another entity or relationship." : "Relationships will appear here as memories are linked."}</p>
          </div>
        )}
      </div>
    </section>
  );
}

function GraphInspector({ entities, entity, edge, edges, entitiesByID, onSelect }: {
  entities: Entity[];
  entity?: Entity;
  edge?: Edge;
  edges: Edge[];
  entitiesByID: Map<string, Entity>;
  onSelect: (selection: Selection) => void;
}) {
  const source = edge && entitiesByID.get(edge.source_entity_id);
  const target = edge && entitiesByID.get(edge.target_entity_id);
  const incident = entity ? edges.filter(item => item.source_entity_id === entity.id || item.target_entity_id === entity.id) : [];
  return (
    <aside className="memory-inspector" aria-label="Relationship inspector">
      <label className="studio-field">
        <span>Inspect entity</span>
        <select value={entity?.id ?? ""} onChange={event => onSelect({ type: "entity", id: event.target.value })}>
          {!entity && <option value="" disabled>Relationship selected</option>}
          {entities.map(option => <option key={option.id} value={option.id}>{entityName(option)}</option>)}
        </select>
      </label>
      {entity && <>
        <div><span className="studio-badge">{caption(entity.entity_type)}</span><h3>{entityName(entity)}</h3></div>
        {entity.summary && <p>{entity.summary}</p>}
        {incident.length > 0 && <label className="studio-field"><span>Relationships</span>
          <select value="" onChange={event => onSelect({ type: "edge", id: event.target.value })}>
            <option value="" disabled>Choose a relationship</option>
            {incident.map(item => <option key={item.id} value={item.id}>{caption(item.relation)} · {item.fact.slice(0, 90)}</option>)}
          </select>
        </label>}
      </>}
      {edge && <>
        <div><span className="studio-badge">Relationship</span><h3>{caption(edge.relation)}</h3></div>
        <div className="memory-graph-endpoints">
          {source && <button className="studio-button" type="button" onClick={() => onSelect({ type: "entity", id: source.id })}>{entityName(source)}</button>}
          <Icon name="arrow" size={15} />
          {target && <button className="studio-button" type="button" onClick={() => onSelect({ type: "entity", id: target.id })}>{entityName(target)}</button>}
        </div>
        <p>{edge.fact}</p>
        <dl>
          <div><dt>Weight</dt><dd>{edge.weight}</dd></div>
          <div><dt>Valid from</dt><dd><time dateTime={edge.valid_from}>{dateTime(edge.valid_from)}</time></dd></div>
          <div><dt>Valid until</dt><dd>{edge.valid_to ? <time dateTime={edge.valid_to}>{dateTime(edge.valid_to)}</time> : "Present"}</dd></div>
        </dl>
      </>}
    </aside>
  );
}
