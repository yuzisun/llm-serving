// Runs the simulator (sim/demo.py and the modules it imports) in Pyodide, off the page's main thread.
// Messages in:  {id, config}   (config = sim.demo.run keyword arguments plus "arm")
// Messages out: {type: "ready"} | {type: "result", id, data} | {type: "error", id, message}
// worker.js?pyodide=<base URL> loads Pyodide from somewhere else (self-hosting, offline testing).
// A module worker: Pyodide 314 no longer supports classic workers.
const PYODIDE = new URL(new URL(location.href).searchParams.get("pyodide") || "https://cdn.jsdelivr.net/pyodide/v314.0.8/full/",
  location.href).href;

const ready = (async () => {
  let loadPyodide;
  try {
    ({ loadPyodide } = await import(PYODIDE + "pyodide.mjs"));
  } catch (e) {
    throw new Error(`could not load the Python runtime from ${PYODIDE} (${e.message || e})`);
  }
  const py = await loadPyodide({ indexURL: PYODIDE });
  const files = await (await fetch("sim-bundle.json")).json();
  for (const [path, text] of Object.entries(files)) {
    py.FS.mkdirTree("/home/pyodide/" + path.split("/").slice(0, -1).join("/"));
    py.FS.writeFile("/home/pyodide/" + path, text);
  }
  py.runPython("import sys; sys.path.insert(0, '/home/pyodide')");
  return py.pyimport("sim.demo").run_json;
})();

ready.then(() => postMessage({ type: "ready" }), (e) => postMessage({ type: "error", id: null, message: e.message || String(e) }));

onmessage = async (ev) => {
  const { id, config } = ev.data;
  try {
    const runJson = await ready;
    postMessage({ type: "result", id, data: JSON.parse(runJson(JSON.stringify(config))) });
  } catch (e) {
    postMessage({ type: "error", id, message: e.message || String(e) });
  }
};
