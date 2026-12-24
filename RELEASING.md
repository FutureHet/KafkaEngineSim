# Versioning, Releases & Rollbacks

This repository uses **Semantic Versioning** (`vMAJOR.MINOR.PATCH`) backed by Git tags, GitHub Releases, and GitHub Pages.

## 1. Checking the Deployed Version
Every build injects version metadata from `package.json`:
- **In the UI:** Header badge (`Kafka Engine vX.Y.Z`) and footer (`vX.Y.Z (ref)`).
- **Programmatically:** `https://<username>.github.io/KafkaEngineSim/build-info.json`

## 2. Cutting a New Release
Make sure your working tree is clean on `main`, update `CHANGELOG.md`, then run:

```bash
npm run release:patch   # bug fixes       (2.0.0 -> 2.0.1)
npm run release:minor   # new features    (2.0.0 -> 2.1.0)
npm run release:major   # breaking change (2.0.0 -> 3.0.0)
# or an explicit version:
bash scripts/release.sh 2.1.0
```

This script verifies `npm run lint` and `npm run build`, bumps `package.json` + `package-lock.json`, creates commit `chore(release): vX.Y.Z`, and creates annotated tag `vX.Y.Z`.

Then push the commit and tag:

```bash
git push origin main --follow-tags
```

Pushing a `v*.*.*` tag automatically:
1. Builds and deploys that exact version to **GitHub Pages**.
2. Packages `kafkaenginesim-vX.Y.Z-dist.tar.gz` and attaches it to a permanent **GitHub Release**.

## 3. Rolling Back or Deploying a Specific Version
Open GitHub → **Actions** → **Deploy Versioned Build to GitHub Pages** → **Run workflow**:
- Set **`ref`** to any previous Git tag (e.g., `v2.0.0`), branch, or commit SHA.
- Click **Run workflow**.

GitHub Actions checks out that exact ref, builds it with Node 22 LTS (`.nvmrc`), and atomically replaces the live GitHub Pages deployment.
