import { useEffect, useMemo, useState } from "react";
import type { CanvasKind } from "../../lib/canvas";
import { Narrative, previewHTML } from "./RichResponse";

function staticSVG(root: Element) {
  const elements = new Set(
    "svg g path line polyline polygon rect circle ellipse text tspan title desc defs marker linearGradient radialGradient stop".split(
      " ",
    ),
  );
  const attributes = new Set(
    "xmlns viewBox preserveAspectRatio width height x y x1 x2 y1 y2 cx cy r rx ry fx fy points d dx dy fill stroke fill-opacity stroke-opacity opacity stroke-width stroke-dasharray stroke-linecap stroke-linejoin text-anchor font-size font-weight dominant-baseline transform marker-start marker-end marker-mid id markerWidth markerHeight refX refY orient offset stop-color stop-opacity gradientUnits gradientTransform".split(
      " ",
    ),
  );
  for (const node of [root, ...root.querySelectorAll("*")]) {
    if (node.namespaceURI !== root.namespaceURI || !elements.has(node.localName)) {
      node.remove();
      continue;
    }
    for (const attr of Array.from(node.attributes)) {
      if (!attributes.has(attr.name)) {
        node.removeAttributeNode(attr);
        continue;
      }
      if (attr.name === "xmlns" && attr.value === root.namespaceURI) continue;
      if (["stroke", "fill", "stop-color"].includes(attr.name)) {
        if (/^var\(--_[a-z-]+\)$/.test(attr.value))
          node.setAttribute(attr.name, attr.value.includes("fill") ? "#ecf2ef" : "#263d32");
        else if (
          !/^(?:[a-z]+|#[a-f0-9]{3,8}|(?:rgb|hsl)a?\([0-9%,. /+-]+\)|url\(#[\w.-]+\))$/i.test(attr.value)
        )
          node.removeAttributeNode(attr);
      } else if (attr.name.startsWith("marker-")) {
        if (!/^url\(#[\w.-]+\)$/.test(attr.value)) node.removeAttributeNode(attr);
      } else if (!/^[\w +.,%()#-]+$/.test(attr.value)) node.removeAttributeNode(attr);
    }
  }
  return new XMLSerializer().serializeToString(root);
}

function Diagram({ source, kind }: { source: string; kind: "mermaid" | "svg" }) {
  const [result, setResult] = useState<{ url?: string; error?: string }>({});
  useEffect(() => {
    let active = true,
      url = "",
      worker: Worker | undefined,
      timer: ReturnType<typeof setTimeout>;
    setResult({});
    function finish(svg: string) {
      if (!active) return;
      const root = new DOMParser().parseFromString(svg, "image/svg+xml").documentElement;
      if (
        root.localName !== "svg" ||
        root.namespaceURI !== "http://www.w3.org/2000/svg" ||
        svg.length > 2 * 1024 * 1024
      ) {
        setResult({ error: "Invalid SVG. Open Edit to inspect its source." });
        return;
      }
      // Preserve declarative shapes only, including when a browser opens the image separately.
      url = URL.createObjectURL(new Blob([staticSVG(root)], { type: "image/svg+xml" }));
      setResult({ url });
    }
    if (kind === "svg") finish(source);
    else {
      try {
        worker = new Worker(new URL("./diagram.worker.ts", import.meta.url));
        worker.onmessage = ({ data }) => {
          clearTimeout(timer);
          worker?.terminate();
          if (data.error) setResult({ error: data.error });
          else finish(data.svg);
        };
        worker.onerror = () => {
          clearTimeout(timer);
          worker?.terminate();
          setResult({ error: "Diagram rendering failed." });
        };
        timer = setTimeout(() => {
          worker?.terminate();
          setResult({ error: "Diagram exceeded the preview time limit." });
        }, 4500);
        worker.postMessage(source);
      } catch {
        setResult({ error: "Diagram preview is unavailable." });
      }
    }
    return () => {
      active = false;
      worker?.terminate();
      clearTimeout(timer);
      if (url) URL.revokeObjectURL(url);
    };
  }, [source, kind]);
  return result.url ? (
    <img
      className="canvas-diagram"
      alt="Canvas diagram"
      src={result.url}
      onError={() => setResult({ error: "Diagram preview is unavailable." })}
    />
  ) : (
    <p role="status">{result.error || "Rendering diagram…"}</p>
  );
}
export function CanvasPreview({
  source,
  kind,
  language,
}: {
  source: string;
  kind: CanvasKind;
  language?: string;
}) {
  const html = useMemo(() => (kind === "html" ? previewHTML(source, true) : ""), [kind, source]);
  switch (kind) {
    case "markdown":
      return <Narrative text={source} />;
    case "html":
      return <iframe title="Canvas HTML preview" referrerPolicy="no-referrer" sandbox="" srcDoc={html} />;
    case "mermaid":
    case "svg":
      return <Diagram source={source} kind={kind} />;
    default:
      return (
        <pre aria-label={language ? language + " source" : "Code source"}>
          <code>{source}</code>
        </pre>
      );
  }
}
