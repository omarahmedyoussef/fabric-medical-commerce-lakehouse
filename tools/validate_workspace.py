"""Static checks on the Fabric Git items (runs in CI before any Spark test).

- every item folder has a valid .platform with a unique logicalId
- notebooks use Fabric's source format and every %run target exists
- pipeline notebook activities point at notebooks that exist in the repo
- the semantic model has Direct Lake partitions and relationships to real columns
- NB_00_Control embeds exactly config/sources.json (single source of truth)
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WS = ROOT / "workspace"
errors = []


def err(msg):
    errors.append(msg)


items = {}
for d in sorted(p for p in WS.iterdir() if p.is_dir()):
    p = d / ".platform"
    if not p.exists():
        err(f"{d.name}: missing .platform")
        continue
    meta = json.loads(p.read_text())
    name, typ = meta["metadata"]["displayName"], meta["metadata"]["type"]
    if d.name != f"{name}.{typ}":
        err(f"{d.name}: folder does not match displayName/type ({name}.{typ})")
    lid = meta["config"]["logicalId"]
    if lid in {v[1] for v in items.values()}:
        err(f"{d.name}: duplicate logicalId")
    items[name] = (typ, lid)

by_id = {lid: name for name, (typ, lid) in items.items()}

for name, (typ, _) in items.items():
    if typ != "Notebook":
        continue
    src = (WS / f"{name}.Notebook" / "notebook-content.py").read_text()
    if not src.startswith("# Fabric notebook source"):
        err(f"{name}: not in Fabric notebook source format")
    for target in re.findall(r"^%run (\S+)", src, flags=re.M):
        if items.get(target, ("",))[0] != "Notebook":
            err(f"{name}: %run {target} -> no such notebook")
    m = re.search(r'"default_lakehouse": "([0-9a-f-]+)"', src)
    if m and by_id.get(m.group(1), "").split("_")[0] != "LH":
        err(f"{name}: default lakehouse {m.group(1)} is not a lakehouse in this repo")
    try:
        compile("\n".join(l for l in src.splitlines() if not l.startswith("%")), name, "exec")
    except SyntaxError as e:
        err(f"{name}: syntax error line {e.lineno}: {e.msg}")


def walk(acts):
    for a in acts:
        yield a
        tp = a.get("typeProperties", {})
        for key in ("activities", "ifTrueActivities", "ifFalseActivities"):
            yield from walk(tp.get(key, []))


for name, (typ, _) in items.items():
    if typ != "DataPipeline":
        continue
    acts = json.loads((WS / f"{name}.DataPipeline" / "pipeline-content.json").read_text())["properties"]["activities"]
    names = [a["name"] for a in walk(acts)]
    for a in walk(acts):
        if a["type"] == "TridentNotebook" and a["typeProperties"]["notebookId"] not in by_id:
            err(f"{name}/{a['name']}: notebookId is not a notebook in this repo")
        for dep in a.get("dependsOn", []):
            if dep["activity"] not in names:
                err(f"{name}/{a['name']}: depends on unknown activity {dep['activity']}")

for name, (typ, _) in items.items():
    if typ != "SemanticModel":
        continue
    d = WS / f"{name}.SemanticModel" / "definition"
    cols = {}
    for t in (d / "tables").glob("*.tmdl"):
        text = t.read_text()
        if "mode: directLake" not in text:
            err(f"{name}/{t.stem}: partition is not Direct Lake")
        cols[t.stem] = set(re.findall(r"^\tcolumn (\S+)", text, flags=re.M))
    for a, b in re.findall(r"fromColumn: (\S+)\n\ttoColumn: (\S+)", (d / "relationships.tmdl").read_text()):
        for ref in (a, b):
            t, c = ref.split(".")
            if c not in cols.get(t, set()):
                err(f"{name}: relationship column {ref} does not exist")
    for t, c in re.findall(r"(\w+)\[(\w+)\]", "".join(p.read_text() for p in d.rglob("*.tmdl"))):
        if t in cols and c not in cols[t]:
            err(f"{name}: DAX references {t}[{c}] which does not exist")

nb00 = (WS / "NB_00_Control.Notebook" / "notebook-content.py").read_text()
embedded = re.search(r'SOURCES_JSON = r"""(.*?)"""', nb00, flags=re.S).group(1)
if json.loads(embedded) != json.loads((ROOT / "config" / "sources.json").read_text()):
    err("NB_00_Control is out of sync with config/sources.json: run python tools/sync_config.py")

if errors:
    print("\n".join("FAIL " + e for e in errors))
    sys.exit(1)
print(f"OK: {len(items)} items validated")
