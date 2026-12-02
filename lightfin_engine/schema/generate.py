#!/usr/bin/env python3
"""Regenerate or check the upstream SBE bindings. Requires a JDK and the pinned SBE jar."""
import argparse
import filecmp
import hashlib
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

VERSION = "1.42.1"
SHA256 = "97de6dd7999f20e9ca2383efd3189a0aa117b0a4d3432f13a393ecff67b2479e"
SCHEMA = Path(__file__).resolve().with_name("lightfin.xml")
ENGINE = SCHEMA.parents[1]


def files(directory):
    patterns = ["Cargo.toml", "src/*.rs", "*.go"]
    return {p.relative_to(directory) for pattern in patterns for p in directory.glob(pattern) if p.is_file()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path, help=f"path to sbe-all-{VERSION}.jar")
    parser.add_argument("--check", action="store_true", help="fail on differences")
    args = parser.parse_args()
    if hashlib.sha256(args.jar.read_bytes()).hexdigest() != SHA256:
        parser.error(f"expected the official sbe-all-{VERSION}.jar")
    with tempfile.TemporaryDirectory() as tmp:
        for language, dest in [("Rust", ENGINE / "generated"), ("Golang", ENGINE.parent / "sdk/go")]:
            stage = Path(tmp, language)
            subprocess.run(["java", "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
                            f"-Dsbe.target.language={language}", f"-Dsbe.output.dir={stage}",
                            "-Dsbe.go.generate.generate.flyweights=true", "-jar", args.jar,
                            SCHEMA], check=True)
            source, target = stage / "lightfin_sbe", dest / "lightfin_sbe"
            if language == "Rust":
                subprocess.run(["rustfmt", "--edition", "2021", source / "src/lib.rs"], check=True)
            before, after = files(target), files(source)
            if args.check:
                if before != after or any(not filecmp.cmp(source/p, target/p, shallow=False) for p in after):
                    sys.exit(f"{target} differs from the schema; regenerate the bindings")
            else:
                for obsolete in before - after:
                    (target / obsolete).unlink()
                shutil.copytree(source, target, dirs_exist_ok=True)


if __name__ == "__main__":
    main()
