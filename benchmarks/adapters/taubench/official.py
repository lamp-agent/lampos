"""Bridge the original Sierra tau-bench retail/airline mock databases using Python 3 stdlib."""
import ast
import copy
import hashlib
import json
import operator
import sys
import types
from pathlib import Path


# sierra-research/tau-bench 59a200c6d575d595120f1cb70fea53cef0632f6b.
# Pin the entire set of tool implementations. Dataset modules are never
# imported. Only these exact in-memory, already-verified source bytes run.
TOOLSET = {
    "retail": "d15477188cb145eab5728a582620ad3f612cc83fea312c1df5710119b4157e39",
    "airline": "70b81e40850772febf527efd9731456ab5223f28c70c4eace986780ff22263b0",
}


def read(folder, path, limit):
    target = (folder / path).resolve()
    if not target.is_relative_to(folder):
        raise ValueError("dataset reference outside domain")
    with target.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("oversized tau input")
    return raw


def emit(value):
    print(json.dumps(value, separators=(",", ":")), flush=True)


def digest(value):
    raw = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(raw.encode()).hexdigest()


def toolset(folder, domain):
    directory = (folder / "tools").resolve()
    if not directory.is_relative_to(folder):
        raise ValueError("unexpected tools directory")
    files = {}
    for path in sorted(directory.glob("*.py")):
        if path.name != "__init__.py":
            if len(files) >= 64:
                raise ValueError("too many tool implementations")
            files[path.name] = read(folder, "tools/" + path.name, 65536).replace(b"\r\n", b"\n")
    fingerprint = hashlib.sha256()
    for name, source in files.items():
        fingerprint.update(name.encode() + b"\0" + source + b"\0")
    if fingerprint.hexdigest() != TOOLSET[domain]:
        raise ValueError("unsupported upstream toolset revision")
    base = types.ModuleType("tau_bench.envs.tool")
    base.Tool = type("Tool", (), {})
    sys.modules[base.__name__] = base
    tools = {}
    for name, source in files.items():
        module = {"__name__": "tau_approved_tool"}
        exec(compile(source, name, "exec"), module)
        for cls in module.values():
            if isinstance(cls, type) and cls.__module__ == "tau_approved_tool" and issubclass(cls, base.Tool):
                tools[cls.get_info()["function"]["name"]] = cls
    return tools


def tasks(folder):
    # Read literal Task(... Action(...)) records. Ignore imports. Reject all
    # executable expressions instead of importing a mounted tasks_test.py.
    source = read(folder, "tasks_test.py", 8 << 20)
    tree = ast.parse(source)

    def value(n):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id in ("Task", "Action") and not n.args:
            if any(kw.arg is None for kw in n.keywords):
                raise ValueError("unsupported dataset argument")
            return {kw.arg: value(kw.value) for kw in n.keywords}
        if isinstance(n, ast.List):
            return [value(x) for x in n.elts]
        return ast.literal_eval(n)

    for statement in tree.body:
        if isinstance(statement, ast.Assign) and any(isinstance(t, ast.Name) and t.id in ("TASKS", "TASKS_TEST") for t in statement.targets):
            return value(statement.value)
    raise ValueError("missing official task list")


def arithmetic(expression):
    # The benchmark's calculator only needs ordinary arithmetic. Bound the
    # expression and arithmetic operations on model-supplied inputs.
    if not isinstance(expression, str) or len(expression) > 160:
        raise ValueError("invalid expression")
    ops = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul, ast.Div: operator.truediv}

    def calc(node):
        if isinstance(node, ast.Constant) and type(node.value) in (int, float):
            return float(node.value)
        if isinstance(node, ast.UnaryOp) and type(node.op) in (ast.UAdd, ast.USub):
            return calc(node.operand) * (-1 if isinstance(node.op, ast.USub) else 1)
        if isinstance(node, ast.BinOp) and type(node.op) in ops:
            return ops[type(node.op)](calc(node.left), calc(node.right))
        raise ValueError("unsupported expression")
    return str(round(calc(ast.parse(expression, mode="eval").body), 2))


def invoke(tools, db, name, args):
    if name not in tools or not isinstance(args, dict) or "data" in args:
        return "Error: unknown tool or arguments"
    try:
        if name == "calculate":
            return arithmetic(args.get("expression"))
        return str(tools[name].invoke(db, **args))
    except (KeyError, TypeError, ValueError, IndexError, ArithmeticError):
        return "Error: rejected tool arguments"


def get_domain(root, domain):
    if domain not in TOOLSET:
        raise ValueError("unknown domain")
    rel = Path("tau_bench", "envs", domain)
    folder = root if root.name == domain else (root / rel).resolve()
    if not folder.is_relative_to(root):
        raise ValueError("domain directory outside dataset")
    tools = toolset(folder, domain)
    tables = ["orders", "products", "users"] if domain == "retail" else ["flights", "reservations", "users"]
    db = {k: json.loads(read(folder, "data/" + k + ".json", 32 << 20)) for k in tables}
    policy = read(folder, "wiki.md", 1 << 20).decode("utf-8")
    rev = digest([TOOLSET[domain], policy, digest(db)])
    return folder, tools, db, policy, rev


def index(root):
    result = []
    for domain in ([root.name] if root.name in TOOLSET else sorted(TOOLSET)):
        folder, tools, baseline, _, rev = get_domain(root, domain)
        for i, task in enumerate(tasks(folder)):
            state = copy.deepcopy(baseline)
            for action in task["actions"]:
                if action["name"] not in ("respond", "transfer_to_human_agents"):
                    invoke(tools, state, action["name"], action.get("kwargs", {}))
            result.append({
                "id": f"tau-{domain}-{i}", "revision": 1, "category": domain, "grader": "tau_state",
                "input": {"official": True, "domain": domain, "instruction": task["instruction"], "state_revision": rev},
                "expected": {"db_sha256": digest(state), "outputs": task.get("outputs", [])},
            })
    emit(result)


def serve(root, domain, wanted):
    _, tools, db, policy, revision = get_domain(root, domain)
    if revision != wanted:
        raise ValueError("business data or policy changed after loading")
    emit({"policy": policy, "tools": [tool.get_info()["function"] for tool in tools.values()]})
    for line in sys.stdin.buffer:
        if len(line) > 65536:
            raise ValueError("oversized action")
        cmd = json.loads(line)
        if cmd.get("op") == "finish":
            emit({"hash": digest(db)})
            return
        action = cmd["action"]
        output = invoke(tools, db, action["name"], action.get("arguments", {}))
        if len(output.encode()) > 131072:
            raise ValueError("tool observation exceeds bound")
        emit({"observation": output})


try:
    mode, root, *args = sys.argv[1:]
    if mode == "index":
        index(Path(root).resolve())
    elif mode == "episode":
        serve(Path(root).resolve(), *args)
    else:
        raise ValueError("unknown operation")
except Exception as exc:
    # Keep records, instructions and tool arguments out of diagnostics.
    print("tau bridge failed (" + type(exc).__name__ + ")", file=sys.stderr)
    sys.exit(1)
