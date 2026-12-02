import argparse
import html
import json
import re
import subprocess
import sys
from pathlib import Path

VERSION = re.compile(r"v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)")


def run(*args):
    return subprocess.check_output(args, text=True).strip()


def git(*args):
    return run("git", *args)


def version(tag):
    match = VERSION.fullmatch(tag)
    return tuple(map(int, match.groups())) if match else None


def latest_tag(ref):
    tags = git("tag", "--merged", ref, "--list", "v*").splitlines()
    return max((tag for tag in tags if version(tag)), key=version, default=None)


def ancestor(commit, ref):
    return subprocess.run(["git", "merge-base", "--is-ancestor", commit, ref], check=False).returncode == 0


def next_minor(previous):
    major, minor, _ = version(previous) if previous else (0, 0, 0)
    return f"v{major}.{minor + 1}.0"


def candidates(ref, previous):
    if previous:
        return git("rev-list", "--first-parent", "--reverse", f"refs/tags/{previous}..{ref}").splitlines()

    # Start with the commit that introduced this workflow, even if its first two runs queue out of order.
    first = git("log", "--first-parent", "--diff-filter=A", "-1", "--format=%H", ref, "--",
                ".github/workflows/tag-release.yml")
    if not first:
        raise SystemExit("The tag workflow is not in the target branch history.")
    return [first, *git("rev-list", "--first-parent", "--reverse", f"{first}..{ref}").splitlines()]


def tag_merges(repo, branch, merged_sha, repo_url):
    ref = f"refs/remotes/origin/{branch}"
    git("fetch", "--tags", "origin", f"refs/heads/{branch}:{ref}")
    if not ancestor(merged_sha, ref):
        raise SystemExit("The merged pull request commit is outside the target branch.")

    matching = git("tag", "--points-at", merged_sha, "--list", "v*").splitlines()
    existing = max((tag for tag in matching if version(tag)), key=version, default=None)
    if existing:
        return existing

    previous = latest_tag(ref)
    for commit in candidates(ref, previous):
        if commit != merged_sha:
            # A queued run may encounter more than one new merge. Direct pushes get no tag.
            raw = run("gh", "api", f"repos/{repo}/commits/{commit}/pulls")
            if not any(pr["merged_at"] and pr["base"]["ref"] == branch
                       and pr["merge_commit_sha"] == commit for pr in json.loads(raw)):
                continue
        tag = next_minor(previous)
        notes = changelog(tag, [previous] if previous else [], repo_url, target=commit)
        subprocess.run(["git", "-c", "user.name=github-actions[bot]", "-c",
                        "user.email=41898282+github-actions[bot]@users.noreply.github.com",
                        "tag", "-a", "--cleanup=verbatim", "-F", "-", tag, commit],
                       input=notes, text=True, check=True)
        git("push", "origin", f"refs/tags/{tag}")
        print(f"{tag} → {commit}", file=sys.stderr)
        if commit == merged_sha:
            return tag
        previous = tag
    raise SystemExit("No release tag could be assigned to the merged commit.")


def changelog(tag, baselines, repo_url, *, target=None):
    target = target or f"refs/tags/{tag}"
    base = max((previous for previous in baselines if version(previous) and
                version(previous) < version(tag) and ancestor(f"refs/tags/{previous}", target)),
               key=version, default=None)
    revision = f"refs/tags/{base}..{target}" if base else target
    commits = git("log", "--format=%H%x09%s", revision).splitlines()
    lines = [f"## {tag}", ""]
    if base:
        lines.extend([f"[{base} → {tag}]({repo_url}/compare/{base}...{tag})", ""])
    for line in commits:
        sha, _, subject = line.partition("\t")
        lines.append(f"- [{sha[:7]}]({repo_url}/commit/{sha}) {html.escape(subject)}")
    return "\n".join(lines) + "\n"


def publish_release(repo, repo_url, tag, output, archive):
    if not version(tag):
        raise SystemExit(f"Invalid release tag: {tag}")
    # Empty output means there are no published releases. Failed API calls fail the job.
    released = run("gh", "api", "--paginate", f"repos/{repo}/releases",
                   "--jq", ".[] | select(.draft == false and .prerelease == false) | .tag_name").splitlines()
    if tag in released:
        assets = run("gh", "release", "view", tag, "--repo", repo,
                     "--json", "assets", "--jq", ".assets[].name").splitlines()
        if archive.name not in assets:
            subprocess.run(["gh", "release", "upload", tag, str(archive), "--repo", repo], check=True)
        return
    output.write_text(changelog(tag, released, repo_url), encoding="utf-8")
    latest = not any(version(previous) and version(previous) > version(tag) for previous in released)
    subprocess.run(["gh", "release", "create", tag, str(archive), "--repo", repo, "--verify-tag",
                    "--title", tag, "--notes-file", str(output), f"--latest={str(latest).lower()}"], check=True)


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    tag = commands.add_parser("tag")
    tag.add_argument("repo")
    tag.add_argument("branch")
    tag.add_argument("merged_sha")
    tag.add_argument("repo_url")
    release = commands.add_parser("release")
    release.add_argument("repo")
    release.add_argument("repo_url")
    release.add_argument("tag")
    release.add_argument("output", type=Path)
    release.add_argument("archive", type=Path)
    args = parser.parse_args()

    if args.command == "tag":
        print(tag_merges(args.repo, args.branch, args.merged_sha, args.repo_url))
    else:
        publish_release(args.repo, args.repo_url, args.tag, args.output, args.archive)


if __name__ == "__main__":
    main()
