"""Package the Linux executable, systemd unit, and dependency license texts."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile

parser = argparse.ArgumentParser()
parser.add_argument("binary", type=Path)
parser.add_argument("--arch", choices=("amd64", "arm64"), required=True)
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
root = Path(__file__).resolve().parents[1]
triple = {"amd64": "x86_64", "arm64": "aarch64"}[args.arch] + "-unknown-linux-gnu"
metadata = json.loads(subprocess.check_output(
    ["cargo", "metadata", "--format-version", "1", "--locked", "--filter-platform", triple], cwd=root))
nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}
packages = {pkg["id"]: pkg for pkg in metadata["packages"]}
included = set()
pending = [metadata["resolve"]["root"]]
while pending:
    pkg = pending.pop()
    if pkg in included:
        continue
    included.add(pkg)
    for dep in nodes[pkg]["deps"]:
        if any(kind["kind"] != "dev" for kind in dep["dep_kinds"]):
            pending.append(dep["pkg"])

with tempfile.TemporaryDirectory() as temp:
    dist = Path(temp) / ("weeny-queue-linux-" + args.arch)
    dist.mkdir()
    shutil.copyfile(args.binary, dist / "weeny-queue")
    (dist / "weeny-queue").chmod(0o755)
    for path in ("README.md", "LICENSE", "packaging/weeny-queue.service"):
        shutil.copy(root / path, dist)
    if (root / "bench/results/README.md").exists():
        shutil.copytree(root / "bench/results", dist / "bench/results")
    notices = dist / "licenses"
    notices.mkdir()
    index = []
    for pkg_id in sorted(included):
        pkg = packages[pkg_id]
        if not pkg["source"]:
            continue
        name = pkg["name"] + "-" + pkg["version"]
        index.append(f"{name}  {pkg['license'] or pkg['license_file']}")
        src = Path(pkg["manifest_path"]).parent
        for f in src.rglob("*"):
            if f.is_file() and f.name.upper().startswith(("LICENSE", "LICENCE", "COPYING", "NOTICE", "COPYRIGHT")):
                dest = notices / name / f.relative_to(src)
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(f, dest)
    (notices / "DEPENDENCIES").write_text("\n".join(index) + "\n")
    args.output.mkdir(parents=True, exist_ok=True)
    with tarfile.open(args.output / (dist.name + ".tar.gz"), "w:gz") as archive:
        archive.add(dist, arcname=dist.name)
