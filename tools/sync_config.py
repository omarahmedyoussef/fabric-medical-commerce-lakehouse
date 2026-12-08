"""Copies config/sources.json into the NB_00_Control notebook (the registry Fabric runs)."""
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
nb = ROOT / "workspace" / "NB_00_Control.Notebook" / "notebook-content.py"
cfg = json.dumps(json.loads((ROOT / "config" / "sources.json").read_text()), indent=1)
text = re.sub(r'SOURCES_JSON = r""".*?"""', lambda m: f'SOURCES_JSON = r"""{cfg}"""', nb.read_text(), flags=re.S)
nb.write_text(text)
print("NB_00_Control updated from config/sources.json")
