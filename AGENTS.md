# Working on this repo

Built from the Valxel template for a product's reporting sink. README.md explains the design; this file
is what to know before changing it.

## Commands

```bash
uv sync
REPORTING_TEST_DATABASE_URL=postgresql://... uv run pytest
uv run reporting-admin check          # reporting.yaml against contracts/
uv run ruff check . && uv run ruff format --check . && uv run mypy
```

Run all of them before you call a change done.

## Where a change goes

| To change | Edit |
| --- | --- |
| Which datasets become reporting tables, which fields each keeps and how | `reporting.yaml`, read by `config.py` |
| Per-field rules (keep, tokenize, generalize, drop) | `rules.py` |
| The sink | `sink.py`; the store in `store.py`, `pgstore.py` |
| Lake and export connectors | `connectors.py` |
| Admin commands | `admin.py` |

## Conventions

- Record what the feature's goal counts with `events.record("<event>")` (from `valxel`): categories only, never a person.
- Audit records (`valxel.audit`) carry ids only; never field values.
- No PHI, tokens or message content in logs, spans, events or error reports.
- A field's data class decides where it may go; `reporting-admin check` must pass.
- Contracts in `contracts/` are written by the SDLC tool from approved designs; don't edit them by hand.

## Don't edit

- `src/reporting/errors.py`: the platform keeps it exact. Change it in valxel-platform/agentic-sdlc.
- The `valxel` library (audit, events, cohorts, telemetry): a dependency, pinned to one version per
  product in `pyproject.toml`. Change it in valxel-platform/valxel-py.
- `.github/workflows/security.yml`, `.github/scripts/`, `contracts/audit/`, `contracts/events/`:
  managed by the platform.
