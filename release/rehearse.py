"""Local-only release rehearsal. Never invokes deploy, signs or uploads artifacts."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
NS = "{http://maven.apache.org/POM/4.0.0}"
EXCLUDED = {"ripple-benchmark", "ripple-console", "ripple-example", "ripple-storage-tck"}


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def model(file):
    return ET.parse(file).getroot()


def prepare(work, version):
    root = model(ROOT / "pom.xml")
    original = root.findtext(NS + "version")
    base = original.removesuffix("-SNAPSHOT")
    require(re.fullmatch(r"\d+\.\d+\.\d+", base), "Expected a release or SNAPSHOT version")
    require(version.split("-")[0] == base,
            "Candidate must match the project version")
    modules = [node.text for node in root.find(NS + "modules")]
    managed = {node.text for node in model(ROOT / "ripple-bom/pom.xml").findall(
        f"{NS}dependencyManagement/{NS}dependencies/{NS}dependency/{NS}artifactId")}
    require(managed == set(modules) - EXCLUDED - {"ripple-bom"}, "BOM does not cover the SDK")
    for module in ["", *modules, "smoke"]:
        source = ROOT / module
        destination = work / module
        destination.mkdir(exist_ok=True)
        pom = source / "pom.xml"
        if module in modules:
            require(model(pom).findtext(f"{NS}parent/{NS}version") == original,
                    f"Parent version drift: {module}")
        xml = pom.read_text()
        require(original in xml, f"Version drift: {pom}")
        xml = xml.replace(original, version)
        require("SNAPSHOT" not in xml, f"Snapshot dependency in {pom}")
        (destination / "pom.xml").write_text(xml)
        if (source / "src").is_dir():
            shutil.copytree(source / "src", destination / "src")
    for name in ["checkstyle.xml", "verify.sh", "release/check_api.py", "release/api-3f3f761.txt"]:
        (work / name).parent.mkdir(exist_ok=True)
        shutil.copy2(ROOT / name, work / name)
    return managed


def verify_tests(work):
    reports = list(work.glob("*/target/surefire-reports/TEST-*.xml"))
    required = {"PostgresTest", "MysqlTest", "FileContractTest", "ConsoleTest", "ObservabilityTest",
                "ReliabilityTest", "SimpleClientTest", "LocalEventsTest", "ExampleTest"}
    count = 0
    for report in reports:
        suite = model(report)
        require(all(int(suite.get(key)) == 0 for key in ("errors", "failures", "skipped")),
                f"Tests failed or skipped in {report.name}")
        if int(suite.get("tests")):
            required.discard(suite.get("name").split(".")[-1])
        count += int(suite.get("tests"))
    require(not required, f"Missing test suites: {required}")
    return count


def stage(work, repo, modules, version, tests):
    output = work / "bundle"
    output.mkdir()
    for module in sorted(modules | {"ripplemq", "ripple-bom", "ripple-console"}):
        prefix = module + "-" + version
        source = repo / "com/ripple" / module / version
        dest = output / source.relative_to(repo)
        dest.mkdir(parents=True)
        suffixes = [".pom"]
        if module not in {"ripplemq", "ripple-bom"}:
            suffixes.append(".jar")
            if (work / module / "src/main/java").is_dir():
                suffixes.extend(["-sources.jar", "-javadoc.jar"])
        for suffix in suffixes:
            file = source / (prefix + suffix)
            require(file.is_file(), f"Missing artifact {file}")
            if suffix.endswith(".jar"):
                with ZipFile(file) as jar:
                    require(jar.testzip() is None, f"Corrupt jar {file}")
                    if suffix == "-javadoc.jar":
                        require("index.html" in jar.namelist(), f"Missing Javadoc in {file}")
                    if suffix == "-sources.jar":
                        require(any(n.endswith(".java") for n in jar.namelist()), f"Missing sources {file}")
            shutil.copyfile(file, dest / file.name)
    (output / "LOCAL-ONLY.txt").write_text(
        f"RippleMQ {version}\nPassed {tests} tests, SDK compatibility and PostgreSQL smoke.\n"
        "Unsigned local candidate only. Public publication not authorized.\n")
    files = sorted(p for p in output.rglob("*") if p.is_file())
    (output / "SHA256SUMS").write_text("".join(
        f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.relative_to(output)}\n" for p in files))
    target = ROOT / "target" / "release"
    target.mkdir(parents=True, exist_ok=True)
    archive = shutil.make_archive(str(work / ("ripple-" + version)), "zip", output)
    shutil.copy2(archive, target)
    print(f"LOCAL RELEASE PASSED: {tests} tests, {len(files) - 1} artifacts, {target / Path(archive).name}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("version", help="e.g. 0.2.0-rc.1")
    parser.add_argument("--cache", type=Path, default=Path.home() / ".m2/repository")
    args = parser.parse_args()
    require(re.fullmatch(r"\d+\.\d+\.\d+-rc\.[1-9]\d*", args.version), "Only local RC versions allowed")
    for key in ("RIPPLE_MYSQL_TEST_URL", "RIPPLE_REDIS_TEST_URL"):
        require(os.environ.get(key), f"Configure isolated test services: {key}")
    with tempfile.TemporaryDirectory(prefix="ripple-release-", dir="/tmp") as temp:
        work = Path(temp)
        modules = prepare(work, args.version)
        repo = work / "repo"
        env = os.environ.copy()
        env.pop("MAVEN_ARGS", None)
        env["RIPPLE_LOCAL_REPOSITORY"] = str(repo)
        env["RIPPLE_DEPENDENCY_CACHE"] = str(args.cache.resolve())
        subprocess.run(["bash", "verify.sh", "clean", "install", "-Plocal-release"],
                       cwd=work, env=env, check=True)
        subprocess.run([sys.executable, "release/check_api.py"], cwd=work, check=True)
        stage(work, repo, modules, args.version, verify_tests(work))


if __name__ == "__main__":
    main()
