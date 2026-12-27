"""Publish the inventoried bytes from the owner's public Gitee repositories."""

from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen


ROOT = Path.cwd().resolve()
CATALOGUE_REPO = "lx-music-plugins"
GITEE = "https://raw.giteeusercontent.com/carlito12345"
REPOSITORIES = {CATALOGUE_REPO, *(f"lx-music-fonts-{i:02}" for i in range(1, 6))}
HOSTS = {"gitee.com", "raw.giteeusercontent.com"}


def git(*args):
    return subprocess.run(["git", *args], check=True).returncode


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def still_valid(path, row):
    return path.is_file() and path.stat().st_size == row["bytes"] and digest(path) == row["sha256"]


def download(row):
    relative = [row["repository"], row["ref"], *row["path"].split("/")]
    if (row["repository"] not in REPOSITORIES or not 0 < row["bytes"] <= 100 * 1024 * 1024
            or not re.fullmatch(r"[0-9a-f]{64}", row["sha256"])
            or any(piece in {".", ".."} or not re.fullmatch(r"[A-Za-z0-9_.-]+", piece) for piece in relative)):
        raise ValueError("Invalid package address in the mirror inventory")
    target = ROOT.joinpath(*relative)
    if still_valid(target, row):
        return row["bytes"]
    target.parent.mkdir(parents=True, exist_ok=True)
    pending = target.with_suffix(target.suffix + ".pending")
    encoded = "/".join(quote(chunk, safe="") for chunk in relative[2:])
    url = f"{GITEE}/{relative[0]}/raw/{relative[1]}/{encoded}"
    request = Request(url, headers={"User-Agent": "LX-Music verified plugin mirror", "Accept-Encoding": "identity"})
    for attempt in range(3):
        try:
            total, checksum = 0, hashlib.sha256()
            with urlopen(request, timeout=25) as response, pending.open("wb") as stream:
                origin = urlsplit(response.geturl())
                if origin.scheme != "https" or origin.hostname not in HOSTS:
                    raise ValueError("Unexpected Gitee asset redirect")
                for chunk in iter(lambda: response.read(256 * 1024), b""):
                    total += len(chunk)
                    if total > row["bytes"]:
                        raise ValueError("Asset exceeds the signed catalogue size")
                    checksum.update(chunk)
                    stream.write(chunk)
            if total != row["bytes"] or checksum.hexdigest() != row["sha256"]:
                raise ValueError("Asset does not match the signed catalogue digest and size")
            pending.replace(target)
            return total
        except (TimeoutError, URLError, ConnectionError) as error:
            if attempt == 2 or isinstance(error, HTTPError) and error.code < 500 and error.code != 429:
                raise
            time.sleep(2 ** attempt)
        finally:
            pending.unlink(missing_ok=True)
    raise AssertionError("Download attempt did not complete")


def publish(paths, message):
    git("add", "--", *paths)
    changes = subprocess.run(["git", "diff", "--cached", "--quiet"]).returncode
    if changes == 1:
        git("commit", "-m", message)
        git("push", "origin", "HEAD:refs/heads/mirror")
    elif changes != 0:
        raise SystemExit("Could not inspect the staged mirror files.")


def main():
    plan_path, catalogue_path = (Path(arg) for arg in sys.argv[1:])
    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    if digest(catalogue_path) != plan["catalogue_sha256"]:
        raise SystemExit("The signed catalogue bytes differ from the mirror inventory.")
    release_catalogue = ROOT / CATALOGUE_REPO / "master" / "catalog-v1.json"
    release_catalogue.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(catalogue_path, release_catalogue)
    shutil.copyfile(plan_path, ROOT / "mirror-plan.json")
    publish([str(release_catalogue.relative_to(ROOT)), "mirror-plan.json"], f"Mirror signed catalogue revision {plan['revision']}")

    repositories = defaultdict(list)
    for row in plan["files"]:
        repositories[row["repository"]].append(row)
    incomplete = []
    for name, rows in repositories.items():
        print(f"Syncing {name}: {len(rows)} files", flush=True)
        errors = []
        with ThreadPoolExecutor(max_workers=3) as pool:
            transfers = {pool.submit(download, row): row["path"] for row in rows}
            for result in as_completed(transfers):
                try:
                    result.result()
                except (OSError, ValueError) as error:
                    errors.append(f"{transfers[result]} ({type(error).__name__})")
        if errors:
            incomplete.append(name)
            print(f"{name}: {len(errors)} failed transfers\n" + "\n".join(errors[:8]), flush=True)
            continue
        publish([name], f"Verify and sync {name} for catalogue {plan['revision']}")
        print(f"{name}: {len(rows)} files verified and published", flush=True)
    if incomplete:
        raise SystemExit("Incomplete repository groups: " + ", ".join(incomplete))


if __name__ == "__main__":
    main()
