# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| `main` | :white_check_mark: Supported (latest development and security fixes) |
| `v1.x` | :white_check_mark: Supported (current release line) |
| `< v1.0` | :x: Not supported |

Security fixes are applied to `main` and released on the `v1.x` line.

## Reporting a Vulnerability

**Please do not open public issues or pull requests for suspected vulnerabilities.**

Report security issues privately through **GitHub Security Advisories** using the repository's **Security → Advisories → Report a vulnerability** form (or `gh security-advisory create` if enabled). Include:

* Affected version/commit, file path, and reproduction steps or advisory/CVE ID
* Impact on the batch feature pipeline, Slurm resource governance, or supply chain
* Suggested remediation, if known

The platform maintainers acknowledge private reports within **2 business days** and coordinate disclosure with the reporter once a fix is validated. Do not rotate or publish exposed credentials until the maintainers have been notified privately.

## Automated Security Gates

Every push and pull request is checked by SHA-pinned GitHub Actions workflows before code can merge into `main`:

* **`ruff`** (`ci.yml`) — linting/formatting and import ordering.
* **`bandit`** (`ci.yml`) — Python SAST for common security flaws.
* **`pip-audit`** (`ci.yml`) — CVE/advisory scanning of installed Python packages.
* **CodeQL** (`codeql.yml`) — semantic taint and data-flow analysis for Python.
* **Gitleaks** (`secret-scan.yml`) — secret, token, and keytab scanning.
* **Dependency Review** (`dependency-review.yml`) — blocks PRs introducing moderate or higher severity vulnerable dependencies (`fail-on-severity: moderate`).
* **CycloneDX SBOM** (`sbom.yml`) — machine-readable JSON SBOM artifact on every build for incident triage.
* **Hash-pinned `requirements.lock`** — SHA-256 pinned runtime, test, lint, security, and SBOM dependencies installed with `pip install --require-hashes -r requirements.lock` in CI.
* **Dual-control `.github/CODEOWNERS`** — explicit human sign-off required for `AGENTS.md`, `.github/workflows/`, `pyproject.toml`, `requirements.lock`, and `slurm/*.sbatch`.

See `docs/RUNBOOK.md` for SBOM/CVE triage and local reproduction of failing CI gates.
