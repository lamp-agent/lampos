// ELK's bundled entry selects its nested-worker endpoint whenever "self" is
// available without a document. Here this worker is the client of that entry.
// Select its in-process layout implementation inside this one-use worker.
Object.defineProperty(globalThis, "document", { value: {}, configurable: true });
Object.defineProperty(globalThis, "self", { value: globalThis, writable: true, configurable: true });
self.onmessage = async (event: MessageEvent<string>) => {
  try {
    const { renderMermaidSVG } = await import("beautiful-mermaid");
    self.postMessage({ svg: renderMermaidSVG(event.data, { bg: "#ffffff", fg: "#273b35" }) });
  } catch {
    self.postMessage({ error: "This diagram cannot be rendered. Open Edit to inspect its source." });
  }
};
