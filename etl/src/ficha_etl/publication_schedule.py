"""Seleção sequencial da próxima competência publicável.

`2026-06` é o baseline do pipeline com identidade fechada na produção. O modo
automático nunca escolhe simplesmente o snapshot mais novo do upstream: publica
uma competência por vez e falha se o próximo mês esperado estiver ausente
enquanto meses posteriores já existem.
"""

from __future__ import annotations

import argparse
import json
import re
from collections.abc import Iterable
from pathlib import Path

from .manifest_json import loads_strict_manifest
from .sources import is_valid_month

PUBLICATION_BASELINE = "2026-06"
_MONTH_RE = re.compile(r"\b[0-9]{4}-(?:0[1-9]|1[0-2])\b")


class PublicationGapError(RuntimeError):
    """Há meses posteriores disponíveis, mas a próxima competência está ausente."""


def _next_month(month: str) -> str:
    if not is_valid_month(month):
        raise ValueError(f"month must be YYYY-MM, got {month!r}")
    year, value = map(int, month.split("-"))
    if value == 12:
        return f"{year + 1:04d}-01"
    return f"{year:04d}-{value + 1:02d}"


def parse_available_months(text: str) -> tuple[str, ...]:
    """Extrai e ordena competências de uma saída humana de `list-snapshots`."""
    return tuple(sorted(set(_MONTH_RE.findall(text))))


def next_publication_month(
    current: str | None,
    available: Iterable[str],
    *,
    baseline: str = PUBLICATION_BASELINE,
) -> str | None:
    """Retorna a única competência que o modo automático pode publicar.

    Antes do baseline, a história antiga é deliberadamente ignorada e o alvo é
    o próprio baseline. A partir dele, o alvo é sempre `current + 1`.

    Se o upstream ainda não chegou ao alvo, retorna ``None``. Se o alvo falta
    mas meses posteriores já existem, falha: ausência negativa não autoriza
    pular uma competência.
    """
    if not is_valid_month(baseline):
        raise ValueError(f"baseline must be YYYY-MM, got {baseline!r}")
    if current and not is_valid_month(current):
        raise ValueError(f"current must be YYYY-MM, got {current!r}")

    months = tuple(sorted(set(available)))
    invalid = [month for month in months if not is_valid_month(month)]
    if invalid:
        raise ValueError(f"invalid available months: {invalid}")
    if not months:
        return None

    target = baseline if not current or current < baseline else _next_month(current)
    if target in months:
        return target

    later = [month for month in months if month > target]
    if later:
        raise PublicationGapError(
            f"expected next publication {target}, but upstream already has later months: {later}"
        )
    return None


def _read_watermark(path: Path, *, opt_in_v11: bool) -> str:
    # Import locally: legacy selection does not need the ETL manifest stack.
    if opt_in_v11:
        from .manifest import _require_opt_in_v11_entry

    if path.is_symlink():
        raise ValueError(f"manifest must not be a symlink: {path}")
    raw = path.read_text(encoding="utf-8")
    manifest = loads_strict_manifest(raw) if opt_in_v11 else json.loads(raw)
    if not isinstance(manifest, dict):
        raise ValueError(f"invalid manifest: {path}")
    current = manifest.get("current")
    snapshots = manifest.get("snapshots")
    if not isinstance(current, str) or not is_valid_month(current):
        raise ValueError(f"invalid current watermark: {path}")
    if not isinstance(snapshots, list) or not snapshots:
        raise ValueError(f"empty or invalid snapshots: {path}")
    dates = set()
    for entry in snapshots:
        if not isinstance(entry, dict):
            raise ValueError(f"invalid snapshot: {path}")
        month = entry.get("date")
        if not isinstance(month, str) or not is_valid_month(month) or month in dates:
            raise ValueError(f"invalid or duplicate snapshot date: {path}")
        if opt_in_v11:
            _require_opt_in_v11_entry(entry)
        dates.add(month)
    if current != max(dates):
        raise ValueError(f"current does not match newest snapshot: {path}")
    return current


def publication_watermark(manifest_dir: Path, *, opt_in_v11: bool) -> str:
    """Use the selected profile; bootstrap 1.1 from legacy only if absent."""
    if opt_in_v11:
        path = manifest_dir / "manifest-atomic-v1.1.json"
        try:
            path.lstat()
        except FileNotFoundError:
            pass
        else:
            return _read_watermark(path, opt_in_v11=True)
    return _read_watermark(manifest_dir / "manifest.json", opt_in_v11=False)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--current", default="")
    source.add_argument("--manifest-dir", type=Path)
    parser.add_argument("--opt-in-v11", action="store_true")
    parser.add_argument("--available-file", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.opt_in_v11 and args.manifest_dir is None:
        parser.error("--opt-in-v11 requires --manifest-dir")
    current = args.current or None
    if args.manifest_dir is not None:
        current = publication_watermark(args.manifest_dir, opt_in_v11=args.opt_in_v11)
    months = parse_available_months(args.available_file.read_text(encoding="utf-8"))
    target = next_publication_month(current, months)
    if target is not None:
        print(target)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
