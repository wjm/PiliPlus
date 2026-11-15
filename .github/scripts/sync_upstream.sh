#!/usr/bin/env bash
# Merges upstream PiliPlus into the checked-out branch, keeping this fork's changes.
#
#  1. Brings the media-kit forks upstream uses into <owner>/media-kit (branch native), so
#     their fixes are not lost to this fork's redirect of all media-kit packages.
#  2. Merges upstream. pubspec.yaml and pubspec.lock never block the merge: pubspec.yaml is
#     upstream's with this fork's changes applied again (fork_pubspec.py), and the lock is
#     left for `flutter pub` to update. Any other conflict stops the run with nothing
#     changed; merge locally then.
#
# Leaves the merge staged but not committed. Writes `merging=true|false` to
# $GITHUB_OUTPUT when set.
#
# Env:
#   OWNER            owner of this fork and of its media-kit fork (required)
#   UPSTREAM         default https://github.com/bggRGjQaUbCoE/PiliPlus.git
#   UPSTREAM_BRANCH  default main
#   MEDIA_KIT_TOKEN  push access to <OWNER>/media-kit; step 1 is skipped without it
#   MEDIA_KIT_REMOTE where the media-kit fork lives; defaults to <OWNER>/media-kit on GitHub
#                    with MEDIA_KIT_TOKEN (set it to test against a local repository)

set -euo pipefail

: "${OWNER:?OWNER is required}"
UPSTREAM="${UPSTREAM:-https://github.com/bggRGjQaUbCoE/PiliPlus.git}"
UPSTREAM_BRANCH="${UPSTREAM_BRANCH:-main}"
SCRIPTS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(git rev-parse --show-toplevel)"

output() {
  if [ -n "${GITHUB_OUTPUT:-}" ]; then echo "$1" >>"$GITHUB_OUTPUT"; fi
}

if git remote get-url upstream >/dev/null 2>&1; then
  git remote set-url upstream "$UPSTREAM"
else
  git remote add upstream "$UPSTREAM"
fi
git fetch --no-tags upstream "$UPSTREAM_BRANCH"
UPSTREAM_REF="upstream/$UPSTREAM_BRANCH"

# 1. media-kit fork
if [ -z "${MEDIA_KIT_TOKEN:-}" ] && [ -z "${MEDIA_KIT_REMOTE:-}" ]; then
  echo "::warning::No media-kit token: $OWNER/media-kit is not updated with upstream's media-kit forks."
else
  upstream_pubspec="$(mktemp)"
  git show "$UPSTREAM_REF:pubspec.yaml" >"$upstream_pubspec"
  work="$(mktemp -d)"
  git clone --quiet --branch native \
    "${MEDIA_KIT_REMOTE:-https://x-access-token:${MEDIA_KIT_TOKEN}@github.com/${OWNER}/media-kit.git}" \
    "$work/media-kit"
  before="$(git -C "$work/media-kit" rev-parse HEAD)"
  while read -r url ref; do
    [ -n "$url" ] || continue
    echo "media-kit: merging $url $ref"
    git -C "$work/media-kit" fetch --quiet --no-tags "$url" "$ref"
    if ! git -C "$work/media-kit" merge --no-ff --no-edit FETCH_HEAD; then
      git -C "$work/media-kit" merge --abort || true
      echo "::error::$url ($ref) conflicts with $OWNER/media-kit native; merge it by hand."
      exit 1
    fi
  done < <(python3 -I "$SCRIPTS/fork_pubspec.py" sources "$upstream_pubspec" "$OWNER")
  if [ "$(git -C "$work/media-kit" rev-parse HEAD)" != "$before" ]; then
    git -C "$work/media-kit" push --quiet origin native
    echo "media-kit: $OWNER/media-kit native updated"
  else
    echo "media-kit: up to date"
  fi
  rm -rf "$work" "$upstream_pubspec"
fi

# 2. PiliPlus
if git merge-base --is-ancestor "$UPSTREAM_REF" HEAD; then
  echo "Already contains $UPSTREAM_REF."
  output merging=false
  exit 0
fi

echo "Merging $(git rev-list --count "HEAD..$UPSTREAM_REF") upstream commits"
git merge --no-ff --no-commit "$UPSTREAM_REF" || true

blocking=()
while IFS= read -r file; do
  case "$file" in
    pubspec.yaml | pubspec.lock)
      git checkout --theirs -- "$file"
      git add -- "$file"
      echo "Took upstream's $file"
      ;;
    *) blocking+=("$file") ;;
  esac
done < <(git diff --name-only --diff-filter=U)

if [ "${#blocking[@]}" -gt 0 ]; then
  git merge --abort
  echo "::error::Upstream conflicts with this fork in: ${blocking[*]}. Merge locally: git fetch upstream && git merge upstream/$UPSTREAM_BRANCH"
  exit 1
fi

python3 -I "$SCRIPTS/fork_pubspec.py" apply "$REPO/pubspec.yaml" "$OWNER"
git add pubspec.yaml
output merging=true
