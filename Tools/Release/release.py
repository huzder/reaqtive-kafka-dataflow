import argparse
import html
import json
import re
import subprocess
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


def tag_merges(repo, branch, merged_sha):
    ref = f"refs/remotes/origin/{branch}"
    git("fetch", "--tags", "origin", f"refs/heads/{branch}:{ref}")
    if not ancestor(merged_sha, ref):
        raise SystemExit("The merged pull request commit is outside the target branch.")

    previous = latest_tag(ref)
    for commit in candidates(ref, previous):
        if commit != merged_sha:
            # A queued run may encounter more than one new merge. Direct pushes get no tag.
            raw = run("gh", "api", f"repos/{repo}/commits/{commit}/pulls")
            if not any(pr["merged_at"] and pr["base"]["ref"] == branch
                       and pr["merge_commit_sha"] == commit for pr in json.loads(raw)):
                continue
        tag = next_minor(previous)
        git("push", "origin", f"{commit}:refs/tags/{tag}")
        print(f"{tag} → {commit}")
        previous = tag


def changelog(tag, releases, repo_url):
    # Choose a released tag on this tag's history, skipping candidates that were never deployed.
    base = max((previous for previous in releases if version(previous) and
                version(previous) < version(tag) and ancestor(f"refs/tags/{previous}", f"refs/tags/{tag}")),
               key=version, default=None)
    revision = f"refs/tags/{base}..refs/tags/{tag}" if base else f"refs/tags/{tag}"
    commits = git("log", "--format=%H%x09%s", revision).splitlines()
    lines = [f"## {tag}", ""]
    if base:
        lines.extend([f"[{base} → {tag}]({repo_url}/compare/{base}...{tag})", ""])
    for line in commits:
        sha, _, subject = line.partition("\t")
        lines.append(f"- [{sha[:7]}]({repo_url}/commit/{sha}) {html.escape(subject)}")
    return "\n".join(lines) + "\n"


def publish_release(repo, repo_url, tag, output):
    if not version(tag):
        raise SystemExit(f"Invalid release tag: {tag}")
    # Empty output means there are no published releases. Failed API calls fail the job.
    released = run("gh", "api", "--paginate", f"repos/{repo}/releases",
                   "--jq", ".[] | select(.draft == false and .prerelease == false) | .tag_name").splitlines()
    if tag in released:
        print(f"Release {tag} already exists.")
        return
    output.write_text(changelog(tag, released, repo_url), encoding="utf-8")
    subprocess.run(["gh", "release", "create", tag, "--repo", repo, "--verify-tag",
                    "--title", tag, "--notes-file", str(output), "--latest"], check=True)


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    latest = commands.add_parser("latest")
    latest.add_argument("ref")
    tag = commands.add_parser("tag")
    tag.add_argument("repo")
    tag.add_argument("branch")
    tag.add_argument("merged_sha")
    release = commands.add_parser("release")
    release.add_argument("repo")
    release.add_argument("repo_url")
    release.add_argument("tag")
    release.add_argument("output", type=Path)
    args = parser.parse_args()

    if args.command == "latest":
        tag = latest_tag(args.ref)
        if not tag:
            raise SystemExit("No release candidate yet. Merge a pull request first.")
        print(tag)
    elif args.command == "tag":
        tag_merges(args.repo, args.branch, args.merged_sha)
    else:
        publish_release(args.repo, args.repo_url, args.tag, args.output)


if __name__ == "__main__":
    main()
