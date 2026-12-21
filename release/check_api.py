"""Compare the protected and public Java API against a reviewed JDK 17 baseline."""
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
BASELINE = ROOT / "release" / "api-3f3f761.txt"


def signatures(root):
    result = set()
    for module in sorted(root.glob("ripple-*")):
        if module.name in {"ripple-benchmark", "ripple-console", "ripple-example", "ripple-storage-tck"}:
            continue
        classes = sorted((module / "target/classes/com/ripple").rglob("*.class"))
        if not classes:
            continue
        output = subprocess.check_output(
            ["javap", "-protected", "-constants", *map(str, classes)], text=True)
        owner = None
        for line in output.splitlines():
            if line.endswith("{"):
                owner = None
                match = re.match(r"public .*?(com\.ripple\.[\w.$]+)", line)
                if match:
                    owner = module.name + " " + match.group(1)
                    result.add(owner + " :: " + line[:-2])
            elif owner and line.startswith(("  public ", "  protected ")):
                result.add(owner + " :: " + line.strip())
    if not result:
        raise SystemExit("No compiled SDK classes found")
    return result


def annotation_default(line):
    prefix, signature = line.split(" :: ", 1)
    module, name = prefix.split()
    file = ROOT / module / "target/classes" / (name.replace(".", "/") + ".class")
    output = subprocess.check_output(["javap", "-v", str(file)], text=True)
    section = output.partition("  " + signature + "\n")[2].split("\n\n", 1)[0]
    return "AnnotationDefault:" in section


def check(current, previous):
    missing = previous - current
    old_types = {line.split(" :: ")[0] for line in previous}
    abstract = {line for line in current - previous
                if line.split(" :: ")[0] in old_types and " :: public abstract " in line
                and " class " not in line and not annotation_default(line)}
    if missing or abstract:
        raise SystemExit("SDK compatibility violation:\n" + "\n".join(sorted(missing | abstract)))
    print(f"API check passed: {len(previous)} baseline, {len(current)} current signatures")


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--print":
        print("\n".join(sorted(signatures(Path(sys.argv[2])))))
    else:
        check(signatures(ROOT), set(BASELINE.read_text().splitlines()))
