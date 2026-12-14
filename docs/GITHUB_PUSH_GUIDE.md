# GitHub handoff guide

This guide explains how to publish the local release checkout to the team's GitHub repository. Verify which checkout contains the latest work before pushing; GitHub is not updated automatically by changes on the VM.

## 1. Check the local checkout

In PowerShell:

```powershell
Set-Location "C:\path\to\smartstock-ai-release"
git status --short --branch
git log -5 --oneline
git remote -v
```

If you have more than one checkout (for example, Windows and the VM), compare their `git log` output and copy/commit the latest intended changes before pushing. Inspect the existing `origin` before changing it. The `.env`, raw data, and generated runtime state are excluded from Git.

## 2. Create an empty repository

On GitHub, create `FiddelMyStick/smartstock-ai` with the visibility you want. Private is a sensible default while the team reviews the code. Do not initialize it with a README, license, or `.gitignore`; this local repository already has history and those files.

## 3. Point the local checkout at GitHub and push

Keep the existing remote unchanged and add a second remote for GitHub:

```powershell
git remote add github https://github.com/FiddelMyStick/smartstock-ai.git
git remote -v
git push -u github main
```

If a `github` remote already exists, inspect `git remote -v` and confirm its URL before changing it. For SSH authentication, use `git@github.com:FiddelMyStick/smartstock-ai.git` as the `github` URL. Never push `.env`, M5 inputs, generated lakehouse data, database state or model artifacts.

## 4. Confirm the result

```powershell
git status --short --branch
git log -1 --oneline --decorate
```

The branch should say it tracks `origin/main`. Verify the GitHub page shows the expected commit and files. Never upload `.env`, M5 CSVs, database volumes, or generated Delta/model data. Add the project teammates as repository collaborators through GitHub's repository settings if they need access.
