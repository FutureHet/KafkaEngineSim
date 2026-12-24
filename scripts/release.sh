#!/usr/bin/env bash
set -euo pipefail

BUMP="${1:-}"
if [[ ! "$BUMP" =~ ^(patch|minor|major|[0-9]+\.[0-9]+\.[0-9]+)$ ]]; then
  echo "Usage: bash scripts/release.sh <patch|minor|major|X.Y.Z>"
  exit 1
fi

if [[ -n "$(git status --porcelain)" ]]; then
  echo "Error: Working tree has uncommitted changes. Commit or stash them before releasing."
  exit 1
fi

echo "==> Running lint & production build..."
npm run lint
npm run build

echo "==> Bumping version (${BUMP})..."
NEW_TAG="$(npm version "$BUMP" --no-git-tag-version)"
VERSION="${NEW_TAG#v}"

echo "==> Rebuilding with version ${NEW_TAG}..."
VITE_BUILD_REF="$NEW_TAG" npm run build

echo "==> Creating release commit and annotated tag ${NEW_TAG}..."
git add package.json package-lock.json
git commit -m "chore(release): ${NEW_TAG}"
git tag -a "$NEW_TAG" -m "Release ${NEW_TAG}"

echo ""
echo "Release ${NEW_TAG} (v${VERSION}) created locally!"
echo "Push commit & tag to trigger GitHub Pages deploy + GitHub Release:"
echo "  git push origin main --follow-tags"
echo ""
echo "To roll back GitHub Pages later, open Actions -> 'Deploy Versioned Build to GitHub Pages' -> Run workflow and enter an older tag (e.g. v2.0.0)."
