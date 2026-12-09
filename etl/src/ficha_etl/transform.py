"""Transform: ZIPs RFB → 3 Parquets + lookups.json.

Pipeline (ADR 0008 + ADR 0009):

    Resolve via fetcher chain  →  Extract ZIPs  →  Load no DuckDB  →
    Write 3 Parquets + lookups.json
"""

from __future__ import annotations

import codecs
import collections
import json
import logging
import os
import re
import shutil
import tempfile
import time
import zipfile
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

import duckdb
from rich.progress import Progress

from . import fetcher as fetcher_mod
from . import metrics as metrics_mod
from . import registry, zip_admission
from .progress import make_progress
from .raw_cohort import RawCohort
from .sources import FileKind, canonical_inventory, is_valid_month

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class ExtractedFile:
    """Arquivo CSV resultante da extração de um ZIP."""

    kind: FileKind
    zip_name: str
    csv_path: Path


# Tabelas pequenas com formato (codigo, descricao). Encoding ISO-8859-1.
_LOOKUP_KINDS: tuple[FileKind, ...] = (
    "cnaes",
    "motivos",
    "municipios",
    "naturezas",
    "paises",
    "qualificacoes",
)

# Layout RFB CNPJ — colunas em ordem (sem header no CSV). Tipos: tudo VARCHAR
# pra evitar surpresas; conversões acontecem nas SELECTs finais.
# Fonte de verdade agora é `registry` (Fase 1, RFC 0001 §8.1). Só mantemos
# alias pros dois símbolos com consumidor real remanescente (test_transform.py);
# `_ESTABELECIMENTO_COLUMNS`/`_SOCIO_COLUMNS` foram removidos por não terem
# mais nenhum consumidor após os call sites migrarem pra `registry.main_table`.
_EMPRESA_COLUMNS = registry.EMPRESA_COLUMNS
_SIMPLES_COLUMNS = registry.SIMPLES_COLUMNS


def extract_zip(zip_path: Path | BinaryIO, dest_dir: Path) -> list[Path]:
    """Extrai um ZIP em `dest_dir`. Devolve lista de paths dos arquivos extraídos."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    paths: list[Path] = []
    with zipfile.ZipFile(zip_path) as zf:
        for member in zf.infolist():
            if member.is_dir():
                continue
            extracted = zf.extract(member, dest_dir)
            paths.append(Path(extracted))
    return paths


def extract_all(
    month: str,
    chain: fetcher_mod.ChainedFetcher | None,
    extract_dir: Path,
    *,
    progress: Progress | None = None,
    reject_empty_estabelecimentos: bool = False,
    cohort: RawCohort | None = None,
    admission_mode: str = "a",
) -> list[ExtractedFile]:
    """Resolve cada ZIP via chain, extrai pra `extract_dir/{kind}/{spec.name}/`.

    RFB publica exatamente 1 CSV por ZIP. A invariante é checada explicitamente
    aqui — se RFB mudar e empacotar arquivos extras (ex.: checksum), falhamos
    loud em vez de pegar silenciosamente o primeiro entry.

    `progress`: barra de progresso já iniciada (rich) pra reusar entre
    chamadas dentro do mesmo `run`; se omitido, cria (e fecha) a sua própria.

    `reject_empty_estabelecimentos`: exige bytes não vazios em cada uma das dez
    partes RFB na execução mensal; permanece opcional porque fixtures históricas
    do ETL usam partes vazias para exercitar cenários sintéticos reduzidos.
    """
    if not is_valid_month(month):
        raise ValueError(f"month must be YYYY-MM, got {month!r}")
    if admission_mode not in ("a", "b"):
        raise ValueError(f"unknown ZIP admission mode: {admission_mode!r}")
    budget = zip_admission.AdmissionBudget() if admission_mode == "b" else None
    inventory = list(canonical_inventory())

    # ── Download em paralelo ────────────────────────────────────────────────
    t_dl = time.monotonic()
    zip_paths = {}
    if cohort is not None:
        if cohort.month != month or chain is not None:
            raise ValueError("cohort requires matching month and no fetcher chain")
    else:
        if chain is None:
            raise ValueError("extract requires a fetcher chain or raw cohort")
        log.info("downloading %d ZIPs in parallel (4 workers)...", len(inventory))
        zip_paths = chain.get_all_parallel(
            [spec.name for spec in inventory],
            workers=4,
        )
    if cohort is None:
        log.info("all ZIPs downloaded in %.0fs", time.monotonic() - t_dl)
    else:
        log.info("extracting %d pinned ZIPs from local cohort", len(inventory))

    # ── Extração sequencial (I/O local, rápido) ─────────────────────────────
    total = len(inventory)
    out: list[ExtractedFile] = []
    owns_progress = progress is None
    progress = progress or make_progress()
    if owns_progress:
        progress.start()
    task_id = progress.add_task("extract ZIPs", total=total)
    try:
        for i, spec in enumerate(inventory, 1):
            t0 = time.monotonic()
            # Give each canonical ZIP its own extraction root: different RFB
            # parts may contain a member with the same internal filename.
            # A shared kind directory would overwrite the earlier part before
            # DuckDB reads it, silently duplicating the later part instead.
            kind_dir = extract_dir / spec.kind / spec.name
            if cohort is None:
                if budget is None:
                    extracted = extract_zip(zip_paths[spec.name], kind_dir)
                else:
                    extracted = zip_admission.extract_admitted_zip(
                        zip_paths[spec.name], kind_dir, budget=budget
                    )
            else:
                with cohort.open_verified(spec.name) as handle:
                    if budget is None:
                        extracted = extract_zip(handle, kind_dir)
                    else:
                        extracted = zip_admission.extract_admitted_zip(
                            handle, kind_dir, budget=budget
                        )
            files = [p for p in extracted if p.is_file()]
            if not files:
                raise RuntimeError(f"zip {spec.name!r} contained no files")
            if len(files) > 1:
                raise RuntimeError(
                    f"zip {spec.name!r} expected exactly 1 CSV, got {len(files)}: "
                    f"{[p.name for p in files]}"
                )
            csv_path = files[0]
            if (
                reject_empty_estabelecimentos
                and spec.kind == "estabelecimentos"
                and csv_path.stat().st_size == 0
            ):
                raise RuntimeError(f"zip {spec.name!r} has an empty estabelecimento CSV")
            size_mb = csv_path.stat().st_size / 1024 / 1024
            log.info(
                "[%d/%d] extracted %s → %.1f MB CSV (%.1fs)",
                i,
                total,
                spec.name,
                size_mb,
                time.monotonic() - t0,
            )
            out.append(ExtractedFile(kind=spec.kind, zip_name=spec.name, csv_path=csv_path))
            progress.update(task_id, description=f"extract {spec.name}", advance=1)
    finally:
        if owns_progress:
            progress.stop()
    return out


_ENCODING_SCAN_CHUNK_BYTES = 8 * 1024 * 1024


def _is_strict_utf8_file(csv_path: Path) -> bool:
    """Valida UTF-8 sobre o arquivo INTEIRO, em streaming.

    O sniff histórico olhava só o primeiro MiB. Em `Empresas0` de 2026-05
    essa amostra era ASCII puro, embora bytes latin-1 aparecessem depois; a
    decisão prematura mandava o arquivo inteiro para utf-8+ignore_errors e
    descartava linhas válidas. A decisão agora cobre todos os bytes.
    """
    decoder = codecs.getincrementaldecoder("utf-8")(errors="strict")
    try:
        with csv_path.open("rb") as src:
            while chunk := src.read(_ENCODING_SCAN_CHUNK_BYTES):
                decoder.decode(chunk, final=False)
        decoder.decode(b"", final=True)
    except UnicodeDecodeError:
        return False
    return True


def _transcode_latin1_to_utf8(csv_path: Path) -> Path:
    """Transcodifica ISO-8859-1 → UTF-8 sem descarte nem substituição.

    ISO-8859-1 define um code point para cada byte 0x00..0xFF, inclusive a
    faixa C1 0x80..0x9F que o scanner `latin-1` do DuckDB rejeita. Portanto
    `decode('latin-1').encode('utf-8')` é um mapeamento total e reversível dos
    bytes de origem para texto UTF-8 válido: nenhum registro precisa de
    `ignore_errors=True`.

    O temporário fica no mesmo filesystem do CSV e existe só durante a leitura
    daquele arquivo, limitando o overhead de disco ao maior CSV individual.
    """
    with tempfile.NamedTemporaryFile(
        mode="wb",
        delete=False,
        dir=csv_path.parent,
        prefix=f".{csv_path.name}.ficha-utf8-",
        suffix=".csv",
    ) as dst:
        temp_path = Path(dst.name)
        try:
            with csv_path.open("rb") as src:
                while chunk := src.read(_ENCODING_SCAN_CHUNK_BYTES):
                    dst.write(chunk.decode("latin-1").encode("utf-8"))
        except Exception:
            temp_path.unlink(missing_ok=True)
            raise
    return temp_path


def _create_table_from_single_csv(
    con: duckdb.DuckDBPyConnection,
    table: str,
    csv_path: Path,
    spec: registry.CsvSpec,
) -> None:
    """Carrega um CSV RFB sem expor bytes latin-1 crus ao DuckDB.

    Arquivos UTF-8 estritos são lidos diretamente. Qualquer arquivo que não
    seja UTF-8 estrito é primeiro transcodificado de ISO-8859-1 para UTF-8 de
    forma lossless. Em ambos os casos o DuckDB recebe exatamente a mesma
    política: `encoding='utf-8', ignore_errors=false`.
    """
    cleanup: Path | None = None
    if _is_strict_utf8_file(csv_path):
        duckdb_path = csv_path
    else:
        cleanup = _transcode_latin1_to_utf8(csv_path)
        duckdb_path = cleanup
        log.info(
            "transcoded %s ISO-8859-1 → UTF-8 before DuckDB (lossless)",
            csv_path.name,
        )

    try:
        select_sql = registry.read_csv_select_sql(
            spec,
            [duckdb_path],
            encoding="utf-8",
            ignore_errors=False,
        )
        con.execute(f"CREATE OR REPLACE TABLE {table} AS\n{select_sql}")
    finally:
        if cleanup is not None:
            cleanup.unlink(missing_ok=True)


def _create_table_from_csvs(
    con: duckdb.DuckDBPyConnection,
    table: str,
    csv_paths: Iterable[Path],
    spec: registry.CsvSpec,
    *,
    per_file_counts: dict[Path, int] | None = None,
) -> None:
    """Cria/recria ``table`` como união lossless de leituras por arquivo.

    O contrato é ``bulk(paths) == UNION(read(path)...)``. Antes de #116, uma
    decisão de encoding tomada pelo primeiro MiB do primeiro arquivo e um
    fallback aplicado ao lote faziam bulk e chunked observarem cardinalidades
    diferentes. Pior: `utf-8 + ignore_errors=True` descartava silenciosamente
    linhas latin-1 válidas.

    Agora cada arquivo passa pela mesma normalização inteira e o DuckDB só lê
    UTF-8 estrito sem `ignore_errors`. Isso preserva bytes C1 (ex. `0x8F` no
    campo `correio_eletronico`) como U+008F em vez de rejeitar ou apagar a
    linha, e mantém arquivos UTF-8 verdadeiros sem mojibake.
    """
    # Reuse each already-materialized DuckDB table to record logical row counts.
    # These counts are tied to the exact parser used by the writer, not to
    # physical newlines (CSV fields can contain quoted newlines).
    if per_file_counts is not None:
        per_file_counts.clear()
    paths = [p for p in csv_paths if p.exists() and p.stat().st_size > 0]
    if not paths:
        col_defs = ", ".join(f"{c} VARCHAR" for c in spec.columns)
        con.execute(f"CREATE OR REPLACE TABLE {table} ({col_defs})")
        return

    _create_table_from_single_csv(con, table, paths[0], spec)
    if per_file_counts is not None:
        per_file_counts[paths[0].resolve()] = int(
            con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        )
    staging = f"__ficha_{table}_csv_part"
    try:
        for csv_path in paths[1:]:
            _create_table_from_single_csv(con, staging, csv_path, spec)
            if per_file_counts is not None:
                per_file_counts[csv_path.resolve()] = int(
                    con.execute(f"SELECT COUNT(*) FROM {staging}").fetchone()[0]
                )
            con.execute(f"INSERT INTO {table} SELECT * FROM {staging}")
    finally:
        con.execute(f"DROP TABLE IF EXISTS {staging}")


_OS_HEADROOM_GB = 6  # OS + runner agent + Python heap + tee + DuckDB overshoots
_MEMORY_FRACTION = 0.65  # never exceed this share of total RAM
_MIN_MEMORY_GB = 2


def _total_ram_gb() -> int | None:
    """Read MemTotal from /proc/meminfo, in GB. None if unreadable (non-Linux)."""
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    kb = int(line.split()[1])
                    return kb // (1024 * 1024)
    except (OSError, ValueError):
        return None
    return None


def pick_memory_limit_gb() -> int:
    """Choose a DuckDB memory_limit (GB) for the current runtime.

    Precedence:
        1. `FICHA_MEMORY_LIMIT_GB` env (operator override)
        2. min(total_ram - _OS_HEADROOM_GB, total_ram * _MEMORY_FRACTION),
           clamped to >= _MIN_MEMORY_GB.
        3. 10 GB fallback (GH Actions 16 GB free tier default).

    Rationale lives next to the PRAGMA call site.
    """
    override = os.environ.get("FICHA_MEMORY_LIMIT_GB", "").strip()
    if override:
        try:
            n = int(override)
            if n >= _MIN_MEMORY_GB:
                log.info("FICHA_MEMORY_LIMIT_GB override: %d GB", n)
                return n
            log.warning(
                "FICHA_MEMORY_LIMIT_GB=%s below floor %d — ignoring", override, _MIN_MEMORY_GB
            )
        except ValueError:
            log.warning("FICHA_MEMORY_LIMIT_GB=%r not an int — ignoring", override)

    total = _total_ram_gb()
    if total is None:
        log.info("could not detect total RAM — defaulting memory_limit to 10 GB")
        return 10

    by_headroom = total - _OS_HEADROOM_GB
    by_fraction = int(total * _MEMORY_FRACTION)
    chosen = max(_MIN_MEMORY_GB, min(by_headroom, by_fraction))
    log.info(
        "auto memory_limit: total=%d GB → headroom=%d, fraction=%d → chose %d GB",
        total,
        by_headroom,
        by_fraction,
        chosen,
    )
    return chosen


def pick_threads() -> int:
    """Choose DuckDB thread count. Defaults to 1 per the spillability brake
    (see PRAGMA call site comment). Override with `FICHA_THREADS` env."""
    override = os.environ.get("FICHA_THREADS", "").strip()
    if override:
        try:
            n = int(override)
            if n >= 1:
                log.info("FICHA_THREADS override: %d", n)
                return n
        except ValueError:
            log.warning("FICHA_THREADS=%r not an int — ignoring", override)
    return 1


# Physical load order for load_main_tables_into_duckdb -- deliberately NOT
# registry.MAIN_TABLES's declared order (empresa, estabelecimento, simples,
# socio; pinned by test_main_tables_order_and_shape). empresa and simples
# both get an in-place dedup rewrite right after they load (see
# _dedupe_cnpj_basico_table); loading both of them before the giant
# estabelecimento table means that rewrite never runs while estabelecimento
# is already resident -- the point of peak memory/disk pressure this
# ordering exists to avoid.
_LOAD_ORDER: tuple[str, ...] = ("empresa", "simples", "estabelecimento", "socio")


def _dedupe_cnpj_basico_table(con: duckdb.DuckDBPyConnection, table: str) -> int:
    """Colapsa `table` (empresa ou simples) para 1 linha por `cnpj_basico`
    não-nulo. Devolve o nº de linhas excedentes encontradas (0 se já limpo).

    W13.1a: `write_cnpjs_parquet` faz LEFT JOIN de `empresa`/`simples` em
    `estabelecimento` por `cnpj_basico` (ver `_cnpjs_chunk_select_sql`); um
    `cnpj_basico` duplicado nessas tabelas multiplica linhas de
    `estabelecimento` no join, e `cnpjs.parquet` termina com mais linhas que
    `estabelecimento` -- o roundtrip-equivalence check falha. A RFB pretende
    1 linha por empresa/optante, mas os dumps brutos não garantem isso;
    `empresa` não tinha checagem nenhuma antes desta função existir, o que
    produziu um mismatch de +532k linhas observado pela primeira vez em
    2026-07.

    NULL em `cnpj_basico` é deliberadamente excluído da contagem e do
    colapso: `COUNT(DISTINCT cnpj_basico)` já ignora NULL (padrão SQL), então
    contar `COUNT(*) - COUNT(DISTINCT ...)` sobre TODAS as linhas reportaria
    N linhas NULL não-relacionadas como "N-1 duplicatas" -- e `PARTITION BY`
    agrupa todo NULL numa única partição independente do resto da linha, o
    que faria `QUALIFY row_number()=1` apagar silenciosamente registros
    NULL-keyed genuinamente distintos, só porque nenhum deles tem chave. Um
    `cnpj_basico` NULL nunca bate no LEFT JOIN de qualquer forma (`NULL =
    NULL` não é verdadeiro em SQL), então essas linhas são inofensivas ao
    invariante de roundtrip que esta função protege -- deixá-las intocadas é
    estritamente mais seguro que adivinhar.

    O desempate do `row_number()` ordena por TODAS as colunas da tabela (via
    o próprio registry, não só `cnpj_basico` -- que é constante dentro da
    sua partição e não desempata nada). RFC 0001 §7.9 exige regra
    determinística pra duplicatas semanticamente diferentes (não uma escolha
    definida-por-implementação de "o que o DuckDB decidir manter"); ordenar
    pela linha inteira garante que a mesma entrada sempre colapsa pro mesmo
    sobrevivente, execução após execução.

    KNOWN GAP, deliberadamente não resolvido aqui (ver issue #76):
    esta função distingue duplicata EXATA (linha inteira idêntica -- colapso
    sem perda de informação nenhuma) de duplicata CONFLITANTE (mesmo
    cnpj_basico, payload diferente -- ex. duas razao_social distintas) e loga
    as duas de forma bem diferente, mas para AMBAS ainda aplica o mesmo
    colapso determinístico (menor valor da linha inteira em ordem
    lexicográfica). RFC 0001 §7.9 lista "regra determinística, quarentena ou
    falha com evidência" como as três respostas aceitáveis pra duplicata
    conflitante; o que está implementado aqui é só a primeira. Falhar o job
    inteiro ou desviar linhas conflitantes pra um artefato de quarentena são
    decisões de comportamento operacional (o job mensal roda sem supervisão)
    que merecem discussão própria antes de implementar, não uma escolha
    unilateral enfiada numa correção de bug -- por isso ficam de fora deste
    fix e viram trabalho de acompanhamento explícito.

    Performático: a sondagem DISTINCT é um único scan agregado; o rewrite
    (window + materialização completa, e a sondagem extra de conflito) só
    roda quando duplicatas realmente existem, então um mês limpo paga ~nada.
    """
    extra_rows = con.execute(
        f"SELECT COUNT(*) FILTER (WHERE cnpj_basico IS NOT NULL) - COUNT(DISTINCT cnpj_basico) "
        f"FROM {table}"
    ).fetchone()[0]
    if extra_rows <= 0:
        return 0

    cols = registry.main_table(table).source.columns
    tiebreak_cols = ", ".join(cols)
    # Struct-of-every-column per row, compared for distinctness per cnpj_basico
    # group: a key whose duplicate rows all pack into the SAME struct is an
    # exact (value-identical after CSV parsing -- not literally "same raw
    # bytes", since this compares parsed DuckDB VARCHAR/struct values)
    # duplicate; a key with >1 distinct struct has rows that genuinely
    # disagree on some field -- that's the case RFC 0001 §7.9 cares about,
    # not mere repetition. `t.` prefix avoids ambiguity against the dupe_keys
    # CTE, which also has a cnpj_basico column.
    #
    # total vs. sample are computed together in one query specifically so the
    # reported total is never silently capped by the sample size: an earlier
    # version of this query had a bare `... LIMIT 5` and then reported
    # `len(result)` as "the number of conflicting keys" -- correct only when
    # there happen to be <=5 of them, silently wrong (undercounting) above
    # that. `list(... ORDER BY ...)[1:5]` (DuckDB list slicing is 1-indexed)
    # takes the sample from the SAME aggregation the count comes from, so the
    # two can never drift apart.
    struct_expr = "{" + ", ".join(f"'{c}': t.{c}" for c in cols) + "}"
    conflicting_total, conflicting_sample = con.execute(
        f"""
        WITH dupe_keys AS (
            SELECT cnpj_basico FROM {table}
            WHERE cnpj_basico IS NOT NULL
            GROUP BY cnpj_basico HAVING COUNT(*) > 1
        ),
        conflicting_keys AS (
            SELECT t.cnpj_basico
            FROM {table} t JOIN dupe_keys dk ON dk.cnpj_basico = t.cnpj_basico
            GROUP BY t.cnpj_basico
            HAVING COUNT(DISTINCT {struct_expr}) > 1
        )
        SELECT COUNT(*), list(cnpj_basico ORDER BY cnpj_basico)[1:5]
        FROM conflicting_keys
        """
    ).fetchone()

    if conflicting_total:
        rows = con.execute(
            f"SELECT DISTINCT {tiebreak_cols} FROM {table} "
            "WHERE cnpj_basico IN (SELECT unnest(?)) "
            f"ORDER BY {tiebreak_cols} LIMIT 21",
            [conflicting_sample],
        ).fetchall()
        log.warning(
            "W13.1a conflict evidence: %s",
            json.dumps(
                {
                    "table": table,
                    "conflicting_keys": conflicting_total,
                    "sample_keys": conflicting_sample,
                    "row_limit": 20,
                    "truncated": len(rows) > 20,
                    "rows": [dict(zip(cols, row)) for row in rows[:20]],
                    "selection_policy": "existing deterministic full-row order; not verified correct",
                },
                ensure_ascii=True,
                sort_keys=True,
            ),
        )

    con.execute(
        f"CREATE OR REPLACE TABLE {table} AS "
        f"SELECT * FROM {table} WHERE cnpj_basico IS NULL "
        "UNION ALL "
        f"SELECT * FROM {table} WHERE cnpj_basico IS NOT NULL "
        f"QUALIFY row_number() OVER (PARTITION BY cnpj_basico ORDER BY {tiebreak_cols}) = 1"
    )

    if conflicting_total:
        sample = ", ".join(conflicting_sample)
        shown = (
            f" (showing {len(conflicting_sample)})"
            if conflicting_total > len(conflicting_sample)
            else ""
        )
        log.error(
            "W13.1a: %s has %d cnpj_basico value(s) with GENUINELY CONFLICTING payloads "
            "(different field values for the same key, not just a repeated row) -- "
            "collapsed to the deterministic full-row-order survivor, but that choice is "
            "NOT verified correct, only reproducible. This pipeline has no fail/quarantine "
            "path for conflicting duplicates yet (known, tracked gap -- see issue #76). "
            "Sample conflicting cnpj_basico%s: %s. Investigate the upstream dump for these "
            "keys before trusting this snapshot for them.",
            table,
            conflicting_total,
            shown,
            sample,
        )
    log.warning(
        "W13.1a: %s had %d duplicate cnpj_basico row(s) (excess rows beyond 1 per "
        "non-null key); collapsed deterministically (full-row order) to 1 row per "
        "cnpj_basico to preserve the cnpjs<->estabelecimento roundtrip invariant. "
        "NULL-keyed rows were left untouched. Investigate the upstream dump if this "
        "count is unexpected.",
        table,
        extra_rows,
    )
    return extra_rows


def load_main_tables_into_duckdb(
    con: duckdb.DuckDBPyConnection,
    extracted: Iterable[ExtractedFile],
) -> int:
    """Carrega Empresa/Estabelecimento/Socio/Simples no DuckDB.

    Devolve a contagem W13.1a (nº total de linhas excedentes em `empresa` e
    `simples` além de 1 por `cnpj_basico` não-nulo, somado entre as duas
    tabelas) -- ver `_dedupe_cnpj_basico_table` pra definição exata e o
    porquê. `transform_snapshot` repassa esse número pro `duplicate_rows` do
    estágio "load_duckdb" (RFC 0001 §16) sem custo de query nova, já que essa
    contagem já era calculada aqui pra decidir se colapsa. Chamadores que não
    precisam do valor (ex.: os testes existentes) simplesmente ignoram o
    retorno -- compatível com o `None` implícito de antes.

    Dedup roda IMEDIATAMENTE após `empresa`/`simples` carregarem -- não como
    uma passada separada depois que as quatro tabelas já estão residentes.
    `registry.MAIN_TABLES` declara a ordem canônica (empresa, estabelecimento,
    simples, socio -- pinada por `test_main_tables_order_and_shape`, não deve
    mudar) mas a ORDEM DE CARGA física usada aqui é deliberadamente diferente:
    `_LOAD_ORDER` carrega as duas tabelas pequenas e dedupáveis (`empresa`,
    `simples`) ANTES da tabela gigante (`estabelecimento`), pra que o rewrite
    completo do dedup nunca aconteça com `estabelecimento` já residente --
    exatamente a janela de maior pressão de memória/disco (RFC 0001 Objetivo
    3: "nenhuma etapa depende de manter todas as tabelas gigantes em
    memória"). Isso é intencionalmente independente da ordem declarativa do
    registry (que documenta o schema, não a estratégia de carga) -- daí ser
    uma constante separada aqui, não uma reordenação de `MAIN_TABLES`.
    """
    by_kind: dict[FileKind, list[Path]] = collections.defaultdict(list)
    for ef in extracted:
        by_kind[ef.kind].append(ef.csv_path)

    total_dupes = 0
    for name in _LOAD_ORDER:
        spec = registry.main_table(name)
        t0 = time.monotonic()
        log.info("loading table '%s' from %d CSV(s)...", spec.name, len(by_kind.get(spec.kind, [])))
        _create_table_from_csvs(con, spec.name, by_kind.get(spec.kind, []), spec.source)
        n = con.execute(f"SELECT COUNT(*) FROM {spec.name}").fetchone()[0]
        log.info(
            "loaded '%s' — %s rows in %.1fs",
            spec.name,
            f"{n:,}",
            time.monotonic() - t0,
        )
        if spec.name in ("empresa", "simples"):
            total_dupes += _dedupe_cnpj_basico_table(con, spec.name)

    return total_dupes


def load_lookup_into_duckdb(
    con: duckdb.DuckDBPyConnection,
    kind: FileKind,
    csv_path: Path,
) -> None:
    """Carrega lookup RFB sem permitir fan-out em joins por codigo.

    Duplicatas identicas e conflitantes sao rejeitadas antes de qualquer writer:
    reduzir por dict ou ANY_VALUE ocultaria divergencias e nao protegeria joins
    de cnpjs, cnpj_cnaes, enderecos, raizes ou socios.
    """
    table = f"lookup_{kind}"
    spec = registry.CsvSpec(columns=("codigo", "descricao"))
    _create_table_from_csvs(con, table, [csv_path], spec)

    duplicate_keys, excess_rows, conflicting_keys, sample_codes = con.execute(
        f"""
        WITH duplicates AS (
            SELECT codigo, COUNT(*) AS rows_per_code,
                   COUNT(DISTINCT struct_pack(descricao := descricao)) AS variants
            FROM {table}
            GROUP BY codigo
            HAVING COUNT(*) > 1
        )
        SELECT COUNT(*), COALESCE(SUM(rows_per_code - 1), 0),
               COALESCE(SUM(CASE WHEN variants > 1 THEN 1 ELSE 0 END), 0),
               list(codigo ORDER BY codigo)[1:5]
        FROM duplicates
        """
    ).fetchone()
    if duplicate_keys:
        # Do not expose a rejected lookup table to a caller catching the error.
        con.execute(f"DROP TABLE {table}")
        raise ValueError(
            f"{table}: duplicate codigo; keys={duplicate_keys}, "
            f"excess_rows={excess_rows}, conflicting_keys={conflicting_keys}, "
            f"sample_codes={sample_codes!r}"
        )


def lookups_dict(con: duckdb.DuckDBPyConnection, kind: FileKind) -> dict[str, str]:
    """Materializa uma lookup como dict codigo → descricao."""
    table = f"lookup_{kind}"
    rows = con.execute(f"SELECT codigo, descricao FROM {table}").fetchall()
    return {str(c): str(d) for c, d in rows}


def write_lookups_json(
    con: duckdb.DuckDBPyConnection,
    output_path: Path,
    *,
    schema_version: str,
    snapshot_date: str,
) -> None:
    """Emite `lookups.json` conforme `web/src/schemas/v1/lookups.ts`."""
    payload = {
        "schema_version": schema_version,
        "snapshot_date": snapshot_date,
        "cnaes": lookups_dict(con, "cnaes"),
        "motivos_situacao_cadastral": lookups_dict(con, "motivos"),
        "municipios": lookups_dict(con, "municipios"),
        "naturezas_juridicas": lookups_dict(con, "naturezas"),
        "paises": lookups_dict(con, "paises"),
        "qualificacoes_socio": lookups_dict(con, "qualificacoes"),
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2))


def write_lookup_parquets(con: duckdb.DuckDBPyConnection, output_dir: Path) -> None:
    """Escreve um parquet para cada lookup, para composição SQL.

    A expressão (codigo, descricao, descricao_normalizada) vem de
    `ficha_py.views.lookup_normalized` (ADR 0017/0019): compilada para SQL
    via Ibis e executada aqui com `COPY TO PARQUET`, porque o writer em si
    (compressão, row group size) fica em SQL bruto por design do ADR 0017 —
    Ibis não abstrai esses knobs, e não precisa: a query em si é o único
    vocabulário que ETL e notebooks precisam compartilhar.
    """
    import ibis
    from ficha_py.views import lookup_normalized

    (output_dir / "lookups").mkdir(parents=True, exist_ok=True)
    ibis_con = ibis.duckdb.from_connection(con)
    for kind in _LOOKUP_KINDS:
        select_sql = ibis.to_sql(lookup_normalized(ibis_con, kind), dialect="duckdb")
        con.execute(
            f"COPY ({select_sql}) TO ? (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)",
            [str(output_dir / "lookups" / f"{kind}.parquet")],
        )


# -----------------------------------------------------------------------------
# Helpers SQL reutilizados nas queries dos parquets
# -----------------------------------------------------------------------------

# Capital social no RFB usa vírgula como separador decimal. Converte pra DOUBLE.
_CAPITAL_SOCIAL_EXPR = "TRY_CAST(REPLACE(emp.capital_social, ',', '.') AS DOUBLE)"


# YYYYMMDD → YYYY-MM-DD. Strings vazias / '0' viram NULL.
def _date_expr(col: str) -> str:
    return (
        f"CASE WHEN {col} IS NULL OR {col} = '' OR {col} = '0' THEN NULL "
        f"ELSE SUBSTR({col}, 1, 4) || '-' || SUBSTR({col}, 5, 2) || '-' || SUBSTR({col}, 7, 2) "
        f"END"
    )


def _cnpj_prefix_buckets(con: duckdb.DuckDBPyConnection, table: str, key: str) -> list[str]:
    """Discover nonempty ASCII CNPJ buckets; retain one for an empty output."""
    rows = con.execute(f"SELECT DISTINCT LEFT({key}, 1) FROM {table} ORDER BY 1").fetchall()
    alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    return [p for (p,) in rows if p and len(p) == 1 and p in alphabet] or ["0"]


def _cnpjs_chunk_select_sql(  # noqa: PLR0913
    est_alias: str,
    emp_alias: str,
    smp_alias: str,
    cnae_map_alias: str,
    *,
    order_by: bool = True,
) -> str:
    """Return the SELECT...FROM...JOIN... SQL for the cnpjs denormalized query.

    Takes table/alias names as parameters so it can be reused by both the
    bucket-partitioned write_cnpjs_parquet (which pre-filters into _est_b /
    _emp_b / _smp_b) and the new chunk-per-ZIP write_cnpjs_parquet_chunked
    (which loads one estabelecimento CSV at a time directly).

    The _cnae_map temp table must already exist in `con` before this SQL is
    executed. Pass order_by=False when a global sort at merge time makes the
    per-chunk ORDER BY redundant (avoids fragile rsplit string manipulation).
    """
    est = est_alias
    emp = emp_alias
    smp = smp_alias
    cm = cnae_map_alias
    return f"""
        SELECT
            {est}.cnpj_basico || {est}.cnpj_ordem || {est}.cnpj_dv AS cnpj,
            {est}.cnpj_basico AS cnpj_base,
            {est}.cnpj_ordem,
            {est}.cnpj_dv,
            {est}.identificador_matriz_filial,

            -- Empresa (denormalizado)
            {emp}.razao_social,
            UPPER(strip_accents({emp}.razao_social)) AS razao_social_normalizada,
            {emp}.natureza_juridica AS natureza_juridica_codigo,
            COALESCE(nj.descricao, '') AS natureza_juridica_descricao,
            {emp}.qualificacao_responsavel AS qualificacao_responsavel_codigo,
            COALESCE(qr.descricao, '') AS qualificacao_responsavel_descricao,
            TRY_CAST(REPLACE({emp}.capital_social, ',', '.') AS DOUBLE) AS capital_social,
            {emp}.porte_empresa,
            {emp}.ente_federativo_responsavel,

            -- Estabelecimento
            {est}.nome_fantasia,
            {est}.situacao_cadastral,
            CASE {est}.situacao_cadastral
                WHEN '01' THEN 'Nula'
                WHEN '02' THEN 'Ativa'
                WHEN '03' THEN 'Suspensa'
                WHEN '04' THEN 'Inapta'
                WHEN '08' THEN 'Baixada'
                ELSE ''
            END AS situacao_cadastral_descricao,
            {_date_expr(f"{est}.data_situacao_cadastral")} AS data_situacao_cadastral,
            {est}.motivo_situacao_cadastral AS motivo_situacao_cadastral_codigo,
            COALESCE(mt.descricao, '') AS motivo_situacao_cadastral_descricao,
            {_date_expr(f"{est}.data_inicio_atividade")} AS data_inicio_atividade,

            -- CNAE (principal + secundários)
            {est}.cnae_fiscal_principal AS cnae_principal_codigo,
            COALESCE(cn_p.descricao, '') AS cnae_principal_descricao,
            CASE WHEN {est}.cnae_fiscal_secundaria IS NULL OR {est}.cnae_fiscal_secundaria = ''
                 THEN []::VARCHAR[]
                 ELSE list_transform(str_split({est}.cnae_fiscal_secundaria, ','), x -> trim(x)) END
                AS cnae_secundario_codigos,
            CASE WHEN {est}.cnae_fiscal_secundaria IS NULL OR {est}.cnae_fiscal_secundaria = ''
                 THEN []::VARCHAR[]
                 ELSE list_transform(
                        list_transform(str_split({est}.cnae_fiscal_secundaria, ','), x -> trim(x)),
                        c -> COALESCE({cm}.m[c], '')
                      ) END
                AS cnae_secundario_descricoes,

            -- Endereço
            {est}.tipo_logradouro,
            {est}.logradouro,
            {est}.numero,
            {est}.complemento,
            {est}.bairro,
            {est}.cep,
            {est}.uf,
            {est}.municipio AS municipio_codigo,
            COALESCE(mn.descricao, '') AS municipio_nome,
            {est}.pais AS pais_codigo,
            COALESCE(ps.descricao, '') AS pais_nome,
            {est}.nome_cidade_exterior,

            -- Contato
            {est}.ddd_1, {est}.telefone_1, {est}.ddd_2, {est}.telefone_2,
            {est}.ddd_fax, {est}.fax, {est}.correio_eletronico,

            -- Estado especial
            {est}.situacao_especial,
            {_date_expr(f"{est}.data_situacao_especial")} AS data_situacao_especial,

            -- Simples / MEI (inline)
            CASE {smp}.opcao_simples WHEN 'S' THEN TRUE WHEN 'N' THEN FALSE ELSE NULL END
                AS opcao_simples,
            {_date_expr(f"{smp}.data_opcao_simples")} AS data_opcao_simples,
            {_date_expr(f"{smp}.data_exclusao_simples")} AS data_exclusao_simples,
            CASE {smp}.opcao_mei WHEN 'S' THEN TRUE WHEN 'N' THEN FALSE ELSE NULL END
                AS opcao_mei,
            {_date_expr(f"{smp}.data_opcao_mei")} AS data_opcao_mei,
            {_date_expr(f"{smp}.data_exclusao_mei")} AS data_exclusao_mei

        FROM {est}
        CROSS JOIN {cm}
        LEFT JOIN {emp} ON {emp}.cnpj_basico = {est}.cnpj_basico
        LEFT JOIN {smp} ON {smp}.cnpj_basico = {est}.cnpj_basico
        LEFT JOIN lookup_naturezas nj ON nj.codigo = {emp}.natureza_juridica
        LEFT JOIN lookup_qualificacoes qr ON qr.codigo = {emp}.qualificacao_responsavel
        LEFT JOIN lookup_motivos mt ON mt.codigo = {est}.motivo_situacao_cadastral
        LEFT JOIN lookup_cnaes cn_p ON cn_p.codigo = {est}.cnae_fiscal_principal
        LEFT JOIN lookup_municipios mn ON mn.codigo = {est}.municipio
        LEFT JOIN lookup_paises ps ON ps.codigo = {est}.pais
        {"ORDER BY cnpj" if order_by else ""}
    """


def write_cnpjs_parquet(
    con: duckdb.DuckDBPyConnection,
    output_path: Path,
) -> None:
    """Produz `cnpjs.parquet`: uma linha por estabelecimento, denormalizado.

    Requer que `load_main_tables_into_duckdb` e os lookups já estejam carregados em `con`.
    Ver ADR 0008 e schema `web/src/schemas/v1/estabelecimento.ts`.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    # Pre-build a MAP scalar (codigo -> descricao) from lookup_cnaes so the
    # secondary-CNAE descriptions can be resolved order-preservingly inside
    # the SELECT. A correlated JOIN-per-element via list_transform doesn't
    # work because list_transform's lambda can't reference outer tables;
    # an unnest+JOIN+re-aggregate would lose registration order across
    # GROUP BY. Indexing into a precomputed MAP keeps the original
    # str_split order intact. The MAP is small (~1300 cnaes × short
    # descricao ≈ <100 KB) so DuckDB can inline it as a constant.
    # See docs/perf-plan-2026-05.md §9.3.
    #
    # GROUP BY codigo + ANY_VALUE(descricao) defends against duplicate
    # codigos in lookup_cnaes — DuckDB's MAP() throws on duplicate keys
    # ("Map keys must be unique"), which would crash the entire
    # write_cnpjs_parquet step on a single dirty row. The RFB CNAE
    # reference table is small (~1300 rows) and historically clean,
    # but this guards against future drift. Per Kilo PR #28 review.
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE _cnae_map AS
        SELECT MAP(list(codigo), list(descricao)) AS m FROM (
            SELECT codigo, ANY_VALUE(descricao) AS descricao
            FROM lookup_cnaes
            GROUP BY codigo
        )
        """
    )
    # W1.3 (docs/perf-plan-2026-05.md §1.3): partition the join by
    # `LEFT(cnpj_basico, 1)` character. The first attempt (run 25859177161)
    # added `WHERE LEFT(est.cnpj_basico, 1) = '0'` to the COPY's main
    # SELECT, but DuckDB's optimizer didn't propagate the predicate
    # across the LEFT JOINs to `empresa` and `simples` — bucket 0 still
    # hashed the full 67M-row empresa and 48M-row simples, hitting the
    # same 95 GiB temp-spill exhaustion.
    #
    # Defensive fix: materialize per-bucket temp tables for *all three*
    # large inputs (estabelecimento, empresa, simples) BEFORE the COPY,
    # so the join's hash inputs are pre-shrunk by ~10×. The COPY then
    # selects from `_est_b` / `_emp_b` / `_smp_b` instead of the full
    # tables. Each bucket's hash-table working set drops to ~700 MB →
    # spill comfortably under the runner's free disk.
    #
    # Each bucket writes to `cnpjs.parquet.parts/part-X.parquet`, then
    # a streaming parquet-to-parquet COPY merges them (no aggregation,
    # no sort → DuckDB row-group-streams it without measurable spill).
    parts_dir = output_path.parent / f"{output_path.stem}.parts"
    if parts_dir.exists():
        shutil.rmtree(parts_dir)
    parts_dir.mkdir(parents=True, exist_ok=True)
    try:
        buckets = _cnpj_prefix_buckets(con, "estabelecimento", "cnpj_basico")
        for _bucket in buckets:
            _part_path = parts_dir / f"part-{_bucket}.parquet"
            log.info("    writing cnpjs bucket %s → %s", _bucket, _part_path.name)
            # Pre-filter the three big inputs into per-bucket temps so
            # the COPY's joins hash ~1/10 of each table instead of the
            # full ~67M-row empresa / ~48M-row simples (which is what
            # the predicate-in-WHERE attempt failed to achieve — see
            # the W1.3 block above).
            for _tbl, _src in (
                ("_est_b", "estabelecimento"),
                ("_emp_b", "empresa"),
                ("_smp_b", "simples"),
            ):
                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE {_tbl} AS "
                    f"SELECT * FROM {_src} WHERE LEFT(cnpj_basico, 1) = '{_bucket}'"
                )
            # Use the shared helper for the SELECT logic; bucket tables
            # _est_b / _emp_b / _smp_b are the aliases used here.
            _select_sql = _cnpjs_chunk_select_sql("_est_b", "_emp_b", "_smp_b", "_cnae_map")
            # ZSTD, not LZ4, for these transient parts. LZ4 was tried here and
            # reverted (review finding on the original PR): LZ4 saves CPU on
            # the throwaway encode but produces larger intermediate files,
            # which INCREASES peak disk usage while parts + spill + the final
            # merged file coexist -- exactly the failure mode this pipeline has
            # hit before (see the OOM/disk-exhaustion history in this
            # function's docstring and write_cnpjs_parquet_chunked's). RFC
            # 0001 §7.10/§13.4 requires comparing CPU, size, AND peak disk at
            # production profile before a codec change; that measurement
            # hasn't been done, so ZSTD stays until it has.
            con.execute(
                f"""
            COPY (
                {_select_sql}
            ) TO '{_part_path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)
            """
            )
            # Drop the bucket temps so their working set + on-disk
            # storage is released before the next iteration starts.
            con.execute("DROP TABLE IF EXISTS _est_b")
            con.execute("DROP TABLE IF EXISTS _emp_b")
            con.execute("DROP TABLE IF EXISTS _smp_b")

        # Stream-concat — parquet-to-parquet without aggregation/sort is
        # row-group streaming in DuckDB; peak memory is just one row
        # group's worth, not the full table. Paths inlined for the same
        # DuckDB 1.5.2 quirk noted on the partition loop above.
        log.info("    merging %d bucket parts → %s", len(buckets), output_path.name)
        _parts_glob = parts_dir / "part-*.parquet"
        con.execute(
            f"""
          COPY (SELECT * FROM read_parquet('{_parts_glob}'))
          TO '{output_path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)
          """
        )
        shutil.rmtree(parts_dir)
    finally:
        # try/finally guarantees _cnae_map is cleaned up even if COPY
        # raises mid-write — important because the same con is reused
        # across write_raizes_parquet / write_socios_parquet, and a
        # lingering _cnae_map could shadow a future re-run of this
        # function. Per Kilo PR #28 review.
        con.execute("DROP TABLE IF EXISTS _cnae_map")


def write_cnpjs_parquet_chunked(
    con: duckdb.DuckDBPyConnection,
    estabelecimento_csv_paths: list[Path],
    output_path: Path,
    *,
    on_chunk: Callable[[metrics_mod.ChunkMetrics], None] | None = None,
    disk_peaks_fn: Callable[[], dict[str, int]] | None = None,
) -> None:
    """Write cnpjs.parquet by loading one estabelecimento CSV at a time.

    Pre-condition: empresa, simples, all lookups already in con.
    Each chunk: load CSV → pre-filter empresa/simples → JOIN → write chunk
    parquet → DROP. Final merge: read_parquet(all chunks) ORDER BY cnpj →
    output_path.
    Peak RAM: ~5 GB vs ~70 GB for full-load approach.

    Each chunk pre-filters `empresa`/`simples` down to just the
    `cnpj_basico` values present in that chunk's `estabelecimento` table
    (Ibis `semi_join`, ADR 0017) before joining. Without this, each chunk's
    JOIN hashes the *full* unfiltered empresa (~70M rows) / simples (~50M
    rows) — the same failure mode `write_cnpjs_parquet`'s digit-bucket
    pre-filter exists to avoid (see the W1.3 comment above it: "bucket 0
    still hashed the full 67M-row empresa... hitting the same 95 GiB
    temp-spill exhaustion"). This chunked writer never got that fix; it hit
    the identical OOM at production scale (run 29661697810: 73.9/73.9 GiB
    temp-spill on chunk 0/10) since prod's RFB data volume finally made a
    single unfiltered chunk-join expensive enough to blow the disk. A
    semi-join (not the bucket digit-match) is used here because chunks are
    RFB's own arbitrary ZIP split, not aligned to any `cnpj_basico` prefix.

    `on_chunk`: callback opcional invocado UMA vez por CSV não-vazio, logo
    depois do DROP TABLE daquele chunk, com um `metrics.ChunkMetrics`
    (index, nome do CSV, wall-clock, linhas/bytes daquele chunk só). RFC
    0001 §16 exige registro por estágio E POR CHUNK -- o agregado do
    `StageMetrics` do estágio "cnpjs_chunked" esconde a variação entre
    chunks, que é justamente onde o incidente histórico de OOM apareceu
    (chunk 0/10, não o total). `None` (default) preserva o comportamento
    anterior sem nenhum overhead de callback.

    Se o processamento de um chunk lançar exceção (ex.: OOM no COPY), o
    chunk é reportado via `on_chunk` com `status="failed"` e
    `error=str(exc)` ANTES da exceção original propagar pra fora desta
    função -- sem isso, o chunk culpado (o dado mais importante pro
    diagnóstico de um crash no meio do writer) simplesmente sumia do
    `metrics.json`, já que o `finally` externo só limpa tabelas/parts_dir,
    não registra nada por chunk. O callback documenta a falha, nunca a
    suprime: a exceção original é sempre re-levantada.

    `rows_written` de cada `ChunkMetrics` vem de `COUNT(*)` sobre o
    PARQUET do chunk já escrito, não da tabela `estabelecimento` de
    entrada -- a contagem de entrada não reflete fan-out real de um JOIN
    (ex.: uma duplicata em `simples` multiplicaria linhas, ver W13.1a
    acima; hoje isso só gera warning, não falha, então usar a contagem de
    entrada deixaria a métrica errada silenciosamente). Falha ao medir
    (stat/COUNT) DEPOIS de um COPY bem-sucedido vira `log.warning` e deixa
    `rows_written`/`bytes_read`/`bytes_written` como `None` -- nunca
    propaga (o parquet do chunk já está gravado corretamente; medir a
    saída é observabilidade, não pode derrubar o pipeline por causa disso).

    `disk_peaks_fn`: callable opcional que devolve o pico de disco (bytes)
    observado ATÉ AGORA no estágio inteiro -- tipicamente
    `StageHandle.disk_peaks_snapshot()`. Pico de RSS/disco POR CHUNK (que a
    RFC 0001 §16 pede "idealmente") NÃO usa uma thread de amostragem nova
    por chunk: chunks individuais frequentemente rodam em menos de 1s (ver
    os testes com fixtures pequenas), e criar/parar um `_DiskPeakSampler` a
    cada chunk desproporcionalizaria o próprio tempo do chunk. Em vez
    disso, o writer espia (sem parar) o MESMO sampler que já está rodando
    pro estágio inteiro -- por isso os três campos de pico em
    `ChunkMetrics` são CUMULATIVOS (o teto visto até aquele chunk, não uma
    medição isolada dele), mesma limitação honesta documentada em
    `metrics._rss_peak_mib`. `None` (default) deixa os três campos de pico
    de cada `ChunkMetrics` como `None` -- não quebra chamadores existentes.
    """
    import ibis

    output_path.parent.mkdir(parents=True, exist_ok=True)
    # Build _cnae_map once — same logic as write_cnpjs_parquet.
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE _cnae_map AS
        SELECT MAP(list(codigo), list(descricao)) AS m FROM (
            SELECT codigo, ANY_VALUE(descricao) AS descricao
            FROM lookup_cnaes
            GROUP BY codigo
        )
        """
    )
    icon = ibis.duckdb.from_connection(con)

    def _materialize(table: str, expr) -> None:
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE {table} AS {ibis.to_sql(expr, dialect='duckdb')}"
        )

    parts_dir = output_path.parent / f"{output_path.stem}.parts"
    if parts_dir.exists():
        shutil.rmtree(parts_dir)
    parts_dir.mkdir(parents=True, exist_ok=True)
    try:
        written_parts: list[Path] = []
        for i, csv_path in enumerate(estabelecimento_csv_paths):
            # Skip empty files — _create_table_from_csvs filters them too,
            # but checking here avoids the table CREATE/DROP overhead.
            if not csv_path.exists() or csv_path.stat().st_size == 0:
                log.info("    chunk %d: skipping empty CSV %s", i, csv_path.name)
                continue

            t_chunk = time.monotonic()
            try:
                log.info(
                    "    chunk %d/%d: loading %s",
                    i,
                    len(estabelecimento_csv_paths),
                    csv_path.name,
                )
                _create_table_from_csvs(
                    con,
                    "estabelecimento",
                    [csv_path],
                    registry.main_table("estabelecimento").source,
                )

                n = con.execute("SELECT COUNT(*) FROM estabelecimento").fetchone()[0]
                if n == 0:
                    log.info("    chunk %d: 0 rows — skipping", i)
                    con.execute("DROP TABLE IF EXISTS estabelecimento")
                    continue

                # Pre-filter empresa/simples to this chunk's cnpj_basico values
                # (semi-join: left table's own columns, no fan-out, one row per
                # match) BEFORE the big projection JOIN below.
                est = icon.table("estabelecimento")
                _materialize("_emp_c", icon.table("empresa").semi_join(est, "cnpj_basico"))
                _materialize("_smp_c", icon.table("simples").semi_join(est, "cnpj_basico"))

                part_path = parts_dir / f"chunk-{i}.parquet"
                # order_by=False: the global merge step sorts by cnpj, so
                # per-chunk ORDER BY is unnecessary and wasteful.
                _select_sql = _cnpjs_chunk_select_sql(
                    "estabelecimento", "_emp_c", "_smp_c", "_cnae_map", order_by=False
                )
                # ZSTD, not LZ4, for these transient chunk parts. LZ4 was
                # tried here and reverted (review finding on the original
                # PR): LZ4 saves CPU on the throwaway encode but produces
                # larger intermediate files, which INCREASES peak disk usage
                # while parts + spill + the final merged file coexist --
                # exactly the failure mode this function's own docstring
                # documents (OOM/95 GiB temp-spill history). RFC 0001
                # §7.10/§13.4 requires comparing CPU, size, AND peak disk at
                # production profile before a codec change; that measurement
                # hasn't been done, so ZSTD stays until it has.
                con.execute(
                    f"""
                    COPY (
                        {_select_sql}
                    ) TO '{part_path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)
                    """
                )
                log.info("    chunk %d: wrote %s", i, part_path.name)
                written_parts.append(part_path)

                con.execute("DROP TABLE IF EXISTS estabelecimento")
                con.execute("DROP TABLE IF EXISTS _emp_c")
                con.execute("DROP TABLE IF EXISTS _smp_c")

                if on_chunk is not None:
                    # rows_written vem do PARQUET já escrito, não de `n`
                    # (a contagem da tabela de ENTRADA, antes dos joins) --
                    # `n` não reflete fan-out real de um JOIN (ex.: uma
                    # duplicata em simples faria write_cnpjs_parquet
                    # multiplicar linhas, ver W13.1a acima; hoje isso só
                    # gera warning, não falha, então a métrica silenciosa
                    # ficaria errada). COUNT(*) sobre parquet é
                    # metadata-only (barato, confirmado na rodada anterior
                    # via _record_parquet_output em transform_snapshot).
                    #
                    # Essas leituras rodam DEPOIS que o chunk já foi
                    # escrito com sucesso -- uma falha aqui (disco cheio
                    # bem na hora do stat, corrupção transitória na
                    # leitura) NUNCA pode derrubar o pipeline por causa de
                    # observabilidade; vira warning e os três campos ficam
                    # None (nunca um valor incorreto), preservando o
                    # parquet de produção já gravado.
                    try:
                        chunk_rows_written = con.execute(
                            f"SELECT COUNT(*) FROM read_parquet('{part_path}')"
                        ).fetchone()[0]
                        chunk_bytes_read = csv_path.stat().st_size
                        chunk_bytes_written = part_path.stat().st_size
                    except (OSError, duckdb.Error) as measure_exc:
                        log.warning(
                            "metrics: falha ao medir chunk %d (%s) após escrita "
                            "bem-sucedida: %s -- rows/bytes ficam None (parquet "
                            "de produção intacto)",
                            i,
                            csv_path.name,
                            measure_exc,
                        )
                        chunk_rows_written = chunk_bytes_read = chunk_bytes_written = None
                    _peaks = disk_peaks_fn() if disk_peaks_fn is not None else {}
                    on_chunk(
                        metrics_mod.ChunkMetrics(
                            index=i,
                            csv_name=csv_path.name,
                            wall_seconds=time.monotonic() - t_chunk,
                            rows_written=chunk_rows_written,
                            bytes_read=chunk_bytes_read,
                            bytes_written=chunk_bytes_written,
                            rss_peak_mib=metrics_mod._rss_peak_mib(),
                            duckdb_tmp_peak_mib=metrics_mod._bytes_to_mib(_peaks.get("duckdb_tmp")),
                            workdir_peak_mib=metrics_mod._bytes_to_mib(_peaks.get("workdir")),
                        )
                    )
            except Exception as exc:
                # O chunk culpado é o dado mais importante pro diagnóstico
                # de um OOM/crash no meio do writer chunked -- sem isso ele
                # simplesmente sumia do metrics.json quando falhava (o
                # `finally` externo só limpa tabelas/parts_dir, não
                # registra nada por chunk). Reporta o que deu pra medir
                # ANTES de deixar a exceção propagar -- a métrica documenta
                # a falha, nunca a suprime (princípio inverso do handling
                # em metrics.py: lá o teardown de métricas não pode
                # mascarar a exceção real; aqui o callback de métrica não
                # pode ENGOLIR uma exceção real). RSS/disco entram aqui
                # também -- o pico até o momento da falha é o dado mais
                # valioso pro diagnóstico (ex.: um OOM costuma aparecer
                # como pico de RSS subindo antes de estourar).
                if on_chunk is not None:
                    _peaks = disk_peaks_fn() if disk_peaks_fn is not None else {}
                    on_chunk(
                        metrics_mod.ChunkMetrics(
                            index=i,
                            csv_name=csv_path.name,
                            wall_seconds=time.monotonic() - t_chunk,
                            status="failed",
                            error=str(exc),
                            rss_peak_mib=metrics_mod._rss_peak_mib(),
                            duckdb_tmp_peak_mib=metrics_mod._bytes_to_mib(_peaks.get("duckdb_tmp")),
                            workdir_peak_mib=metrics_mod._bytes_to_mib(_peaks.get("workdir")),
                        )
                    )
                raise

        if not written_parts:
            # No chunks written — produce an empty parquet with the right schema.
            # This shouldn't happen in production but is a safe fallback.
            # Use write_cnpjs_parquet with zero rows rather than read_parquet([])
            # which crashes DuckDB (cannot infer schema from empty list).
            log.warning("write_cnpjs_parquet_chunked: no chunks written; output will be empty")
            write_cnpjs_parquet(con, output_path)
            return

        # Merge all chunk parquets → final output, sorted globally by cnpj.
        log.info(
            "    merging %d chunk parts → %s (ORDER BY cnpj)", len(written_parts), output_path.name
        )
        _parts_glob = parts_dir / "chunk-*.parquet"
        con.execute(
            f"""
            COPY (
                SELECT * FROM read_parquet('{_parts_glob}') ORDER BY cnpj
            ) TO '{output_path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)
            """
        )
        shutil.rmtree(parts_dir)
    finally:
        con.execute("DROP TABLE IF EXISTS _cnae_map")
        con.execute("DROP TABLE IF EXISTS estabelecimento")
        con.execute("DROP TABLE IF EXISTS _emp_c")
        con.execute("DROP TABLE IF EXISTS _smp_c")
        # Clean up parts dir on error (success path already removed it above).
        shutil.rmtree(parts_dir, ignore_errors=True)


def write_raizes_parquet_from_cnpjs(
    con: duckdb.DuckDBPyConnection,
    cnpjs_path: Path,
    output_path: Path,
) -> None:
    """Compute raizes.parquet from cnpjs.parquet without empresa/estabelecimento in DuckDB.

    All fields needed for raizes are available in the already-written cnpjs.parquet:
    - Company fields (razao_social, natureza_juridica, etc.) via ANY_VALUE per cnpj_base
    - Counts (qtd_estabelecimentos, qtd_estabelecimentos_ativos) via COUNT
    - ufs_atuacao / cnaes_principais_distintos via two-step pre-dedup (W1.1 pattern)
    - Matriz fields via QUALIFY ROW_NUMBER() OVER (PARTITION BY cnpj_base ORDER BY cnpj) = 1
      WHERE identificador_matriz_filial = '1'

    Output schema matches write_raizes_parquet exactly.

    Queries em Ibis (ADR 0017), compiladas para SQL DuckDB — mesmo padrão de
    `write_socios_parquet`/`write_lookup_parquets`. As FRONTEIRAS de
    materialização (6 TEMP TABLEs na mesma ordem) são preservadas de propósito:
    o perf-plan §1.1 mostra que a forma exata da execução — pre-dedup de dois
    passos, materialização em etapas — é o que segura o OOM histórico do raizes.
    Trocar isso por uma expressão Ibis única (um só SELECT) deixaria o DuckDB
    decidir a materialização e poderia regredir a memória; por isso cada temp
    table é uma expressão Ibis própria, materializada aqui. As listas distintas
    usam `.distinct().collect()` (compila para o two-step seguro), NUNCA
    `collect(distinct=True)` (ver docs/ibis-raizes-benchmark-2026-07-18.md).
    Equivalência bit-a-bit coberta por test_write_raizes_from_cnpjs_matches_original.
    """
    import ibis
    from ibis import _

    output_path.parent.mkdir(parents=True, exist_ok=True)
    cnpjs_glob = str(cnpjs_path)

    # _cnpjs_slim continua em SQL bruto: é I/O (read_parquet + projeção), não
    # vocabulário analítico — mesmo princípio que mantém read_csv/COPY raw.
    # Materialize once — reading cnpjs.parquet multiple times via CTEs causes
    # repeated scans of a potentially large file; temp tables are read once.
    log.info("    materializing _cnpjs_slim from cnpjs.parquet...")
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _cnpjs_slim AS
        SELECT
            cnpj,
            cnpj_base,
            identificador_matriz_filial,
            situacao_cadastral,
            data_inicio_atividade,
            cnae_principal_codigo,
            uf,
            municipio_codigo,
            municipio_nome,
            cnae_principal_descricao,
            razao_social,
            razao_social_normalizada,
            natureza_juridica_codigo,
            natureza_juridica_descricao,
            capital_social,
            porte_empresa,
            ente_federativo_responsavel
        FROM read_parquet('{cnpjs_glob}')
        """
    )

    icon = ibis.duckdb.from_connection(con)

    def _materialize(table: str, expr) -> None:
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE {table} AS {ibis.to_sql(expr, dialect='duckdb')}"
        )

    def _dedup(col: str):
        """1º passo do two-step W1.1: SELECT DISTINCT cnpj_base, <col> (não vazio).

        O 2º passo (`.collect().sort()`) roda no agg abaixo e compila para
        ARRAY_AGG + list_sort — a forma spillável de produção, NÃO
        ARRAY_AGG(DISTINCT) (ver docs/ibis-raizes-benchmark-2026-07-18.md).
        """
        slim = icon.table("_cnpjs_slim")
        return (
            slim.filter(slim[col].notnull() & (slim[col] != "")).select("cnpj_base", col).distinct()
        )

    # W1.1 pattern: two-step pre-dedup for list aggregates.
    log.info("    materializing _raizes_ufs / _raizes_cnaes pre-dedup tables...")
    _materialize("_raizes_ufs", _dedup("uf"))
    _materialize(
        "_raizes_ufs_agg",
        icon.table("_raizes_ufs").group_by("cnpj_base").agg(ufs_atuacao=_.uf.collect().sort()),
    )
    _materialize("_raizes_cnaes", _dedup("cnae_principal_codigo"))
    _materialize(
        "_raizes_cnaes_agg",
        icon.table("_raizes_cnaes")
        .group_by("cnpj_base")
        .agg(cnaes_principais_distintos=_.cnae_principal_codigo.collect().sort()),
    )

    log.info("    materializing _raizes_counts...")
    slim = icon.table("_cnpjs_slim")
    _materialize(
        "_raizes_counts",
        slim.group_by("cnpj_base").agg(
            qtd_estabelecimentos=_.count().cast("int32"),
            qtd_estabelecimentos_ativos=_.count(where=_.situacao_cadastral == "02").cast("int32"),
        ),
    )

    log.info("    materializing _raizes_empresa (company fields per cnpj_base)...")
    _empresa_fields = (
        "razao_social",
        "razao_social_normalizada",
        "natureza_juridica_codigo",
        "natureza_juridica_descricao",
        "capital_social",
        "porte_empresa",
        "ente_federativo_responsavel",
    )
    _materialize(
        "_raizes_empresa",
        slim.group_by("cnpj_base").agg(**{f: slim[f].arbitrary() for f in _empresa_fields}),
    )

    log.info("    materializing _raizes_matriz...")
    # QUALIFY ROW_NUMBER() OVER (PARTITION BY cnpj_base ORDER BY cnpj) = 1 →
    # row_number do Ibis é 0-based, então filtramos == 0.
    _mf = slim.filter(slim.identificador_matriz_filial == "1")
    _rn = ibis.row_number().over(group_by=_mf.cnpj_base, order_by=_mf.cnpj)
    _materialize(
        "_raizes_matriz",
        _mf.mutate(_rn=_rn)
        .filter(_._rn == 0)
        .select(
            "cnpj_base",
            data_inicio_atividade_matriz=_.data_inicio_atividade,
            uf_matriz=_.uf,
            municipio_matriz_codigo=_.municipio_codigo,
            municipio_matriz_nome=_.municipio_nome,
            cnae_principal_matriz_codigo=_.cnae_principal_codigo,
            cnae_principal_matriz_descricao=_.cnae_principal_descricao,
        ),
    )

    # Drop the wide slim table now that all temp aggregates are built.
    con.execute("DROP TABLE IF EXISTS _cnpjs_slim")

    log.info("    joining + writing raizes.parquet from cnpjs (bucketed)...")
    # Production run 31435386961 proved that the global four-way LEFT JOIN
    # spills ~71 GiB and fills 99.5% of the Actions filesystem. The eager
    # aggregates above are already safe; bound only this final operator by
    # first character of cnpj_base, preserving the exact projection/join semantics.
    parts_dir = output_path.parent / f"{output_path.stem}.parts"
    shutil.rmtree(parts_dir, ignore_errors=True)
    parts_dir.mkdir(parents=True, exist_ok=True)
    bucket_tables = (
        "_raizes_empresa_b",
        "_raizes_counts_b",
        "_raizes_ufs_agg_b",
        "_raizes_cnaes_agg_b",
        "_raizes_matriz_b",
    )
    bucket_sources = (
        ("_raizes_empresa", "_raizes_empresa_b"),
        ("_raizes_counts", "_raizes_counts_b"),
        ("_raizes_ufs_agg", "_raizes_ufs_agg_b"),
        ("_raizes_cnaes_agg", "_raizes_cnaes_agg_b"),
        ("_raizes_matriz", "_raizes_matriz_b"),
    )
    _empty = ibis.literal([], type="array<string>")
    try:
        written_parts: list[Path] = []
        for prefix in _cnpj_prefix_buckets(con, "_raizes_empresa", "cnpj_base"):
            log.info("      raizes bucket %s: materializing inputs", prefix)
            for source, target in bucket_sources:
                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE {target} AS "
                    f"SELECT * FROM {source} WHERE LEFT(cnpj_base, 1) = '{prefix}'"
                )
            roots = con.execute("SELECT COUNT(*) FROM _raizes_empresa_b").fetchone()[0]
            if roots == 0:
                for table in bucket_tables:
                    con.execute(f"DROP TABLE IF EXISTS {table}")
                continue
            emp = icon.table("_raizes_empresa_b")
            cnt = icon.table("_raizes_counts_b")
            ufs = icon.table("_raizes_ufs_agg_b")
            cnaes = icon.table("_raizes_cnaes_agg_b")
            mat = icon.table("_raizes_matriz_b")
            expr = (
                emp.left_join(cnt, emp.cnpj_base == cnt.cnpj_base)
                .left_join(ufs, emp.cnpj_base == ufs.cnpj_base)
                .left_join(cnaes, emp.cnpj_base == cnaes.cnpj_base)
                .left_join(mat, emp.cnpj_base == mat.cnpj_base)
                .select(
                    "cnpj_base",
                    *_empresa_fields,
                    qtd_estabelecimentos=cnt.qtd_estabelecimentos.coalesce(0),
                    qtd_estabelecimentos_ativos=cnt.qtd_estabelecimentos_ativos.coalesce(0),
                    ufs_atuacao=ufs.ufs_atuacao.coalesce(_empty),
                    cnaes_principais_distintos=cnaes.cnaes_principais_distintos.coalesce(_empty),
                    data_inicio_atividade_matriz=mat.data_inicio_atividade_matriz,
                    uf_matriz=mat.uf_matriz,
                    municipio_matriz_codigo=mat.municipio_matriz_codigo,
                    municipio_matriz_nome=mat.municipio_matriz_nome,
                    cnae_principal_matriz_codigo=mat.cnae_principal_matriz_codigo,
                    cnae_principal_matriz_descricao=mat.cnae_principal_matriz_descricao,
                )
            )
            part = parts_dir / f"bucket-{prefix}.parquet"
            con.execute(
                f"COPY ({ibis.to_sql(expr, dialect='duckdb')}) "
                f"TO '{part}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)"
            )
            written_parts.append(part)
            log.info("      raizes bucket %s: wrote %d roots", prefix, roots)
            for table in bucket_tables:
                con.execute(f"DROP TABLE IF EXISTS {table}")
        if not written_parts:
            raise RuntimeError("raizes final join produced no bucket parts")
        parts = ", ".join(repr(str(p)) for p in written_parts)
        con.execute(
            f"COPY (SELECT * FROM read_parquet([{parts}])) "
            f"TO '{output_path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)"
        )
    finally:
        for table in bucket_tables:
            con.execute(f"DROP TABLE IF EXISTS {table}")
        shutil.rmtree(parts_dir, ignore_errors=True)

    # Free all temp tables.
    for tbl in (
        "_raizes_empresa",
        "_raizes_counts",
        "_raizes_ufs",
        "_raizes_ufs_agg",
        "_raizes_cnaes",
        "_raizes_cnaes_agg",
        "_raizes_matriz",
    ):
        con.execute(f"DROP TABLE IF EXISTS {tbl}")


def write_cnpj_contatos_parquet(
    con: duckdb.DuckDBPyConnection,
    output_path: Path,
) -> None:
    """Produz `cnpj_contatos.parquet`: reverse contact lookup (telefones, fax, email).

    Privacy posture: phones and emails are PII, but RFB publishes them publicly already.
    This parquet is just a re-shape of public data with no enrichment, no new exposure.
    Ver docs/perf-plan-2026-05.md §12.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    log.info("    writing cnpj_contatos.parquet...")

    con.execute(
        """
        COPY (
          -- telefone_1
          SELECT cnpj_basico || cnpj_ordem || cnpj_dv AS cnpj,
                 cnpj_basico AS cnpj_base,
                 'telefone' AS tipo,
                 ddd_1 || telefone_1 AS valor,
                 1::INTEGER AS posicao
          FROM estabelecimento
          WHERE telefone_1 IS NOT NULL AND telefone_1 <> ''
            AND ddd_1 IS NOT NULL AND ddd_1 <> ''
          UNION ALL
          -- telefone_2
          SELECT cnpj_basico || cnpj_ordem || cnpj_dv,
                 cnpj_basico,
                 'telefone',
                 ddd_2 || telefone_2,
                 2::INTEGER
          FROM estabelecimento
          WHERE telefone_2 IS NOT NULL AND telefone_2 <> ''
            AND ddd_2 IS NOT NULL AND ddd_2 <> ''
          UNION ALL
          -- fax
          SELECT cnpj_basico || cnpj_ordem || cnpj_dv,
                 cnpj_basico,
                 'fax',
                 ddd_fax || fax,
                 0::INTEGER
          FROM estabelecimento
          WHERE fax IS NOT NULL AND fax <> ''
            AND ddd_fax IS NOT NULL AND ddd_fax <> ''
          UNION ALL
          -- email
          SELECT cnpj_basico || cnpj_ordem || cnpj_dv,
                 cnpj_basico,
                 'email',
                 correio_eletronico,
                 0::INTEGER
          FROM estabelecimento
          WHERE correio_eletronico IS NOT NULL AND correio_eletronico <> ''
          ORDER BY tipo, valor, cnpj
        ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)
        """,
        [str(output_path)],
    )


def _has_lookup_table(con: duckdb.DuckDBPyConnection, table: str) -> bool:
    """Return whether an optional lookup table is available.

    Production loads all lookups before analytical writes. Standalone callers
    may exercise a writer without them; those calls still emit the description
    column as NULL instead of failing the whole materialization.
    """
    row = con.execute(
        "SELECT 1 FROM duckdb_tables() WHERE table_name = ? LIMIT 1", [table]
    ).fetchone()
    return row is not None


def write_cnpj_cnaes_parquet(
    con: duckdb.DuckDBPyConnection,
    output_path: Path,
) -> None:
    """Produz `cnpj_cnaes.parquet`: índice reverso autocontido por CNAE.

    O lookup parquet de CNAE continua existindo como projeção auxiliar barata,
    mas cada associação carrega também a descrição para que consumidores não
    precisem de join só para interpretar/renderizar o resultado.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    log.info("writing %s", output_path.name)

    has_lookup = _has_lookup_table(con, "lookup_cnaes")
    description_sql = "l.descricao" if has_lookup else "NULL::VARCHAR"
    join_sql = "LEFT JOIN lookup_cnaes l ON l.codigo = a.cnae_codigo" if has_lookup else ""
    con.execute(f"""
        COPY (
          WITH associations AS (
            SELECT
              cnpj_basico || cnpj_ordem || cnpj_dv AS cnpj,
              cnpj_basico AS cnpj_base,
              cnae_fiscal_principal AS cnae_codigo,
              0::INTEGER AS posicao
            FROM estabelecimento
            WHERE cnae_fiscal_principal IS NOT NULL
              AND cnae_fiscal_principal <> ''
            UNION ALL
            SELECT
              cnpj_basico || cnpj_ordem || cnpj_dv,
              cnpj_basico,
              trim(s.value) AS cnae_codigo,
              s.idx::INTEGER AS posicao
            FROM estabelecimento,
                 LATERAL (
                   SELECT idx, unnest AS value
                   FROM (
                     SELECT generate_subscripts(arr, 1) AS idx, unnest(arr) AS unnest
                     FROM (SELECT str_split(cnae_fiscal_secundaria, ',') AS arr) t
                   )
                 ) s
            WHERE cnae_fiscal_secundaria IS NOT NULL
              AND cnae_fiscal_secundaria <> ''
          )
          SELECT
            a.cnpj,
            a.cnpj_base,
            a.cnae_codigo,
            {description_sql} AS cnae_descricao,
            a.posicao
          FROM associations a
          {join_sql}
          ORDER BY a.cnae_codigo, a.posicao, a.cnpj_base
        ) TO '{output_path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)
    """)


# Top-10 logradouro abbreviations per perf-plan §7.2 (covers ≥90% of variation).
_LOGRADOURO_ABBREVS: dict[str, str] = {
    "R": "RUA",
    "AV": "AVENIDA",
    "TV": "TRAVESSA",
    "AL": "ALAMEDA",
    "PCA": "PRACA",
    "PC": "PRACA",
    "EST": "ESTRADA",
    "ROD": "RODOVIA",
    "VL": "VILA",
    "LG": "LARGO",
}


def write_enderecos_parquet(
    con: duckdb.DuckDBPyConnection,
    output_path: Path,
) -> None:
    """Produz `enderecos.parquet`: reverse lookup autocontido por endereço e município.

    Ordenado por (uf, municipio_codigo, logradouro_normalizado, numero) para que
    buscas por UF+município e logradouro usem min/max row-group pruning.
    `municipio_nome` é denormalizado do lookup pequeno; o lookup parquet continua
    auxiliar e nunca é necessário só para interpretar uma linha de endereço.
    Ver docs/perf-plan-2026-05.md §7 e ADR 0023.

    Quando o logradouro não começa com um tipo conhecido, acrescenta tipo_logradouro
    separado (origem RFB) antes de normalizar. Um prefixo já explícito no
    logradouro prevalece, evitando duplicação e preservando conflitos para
    diagnóstico separado.

    Normalização vetorizada em DuckDB (UPPER, strip_accents e espaços).
    Os prefixos conhecidos vêm da mesma tabela de abreviações usada pelo MAP.
    A verificação do prefixo adiciona trabalho ao writer; medir o custo
    sobre um volume representativo antes de publicar novo snapshot.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    log.info("    writing enderecos.parquet...")
    abbrev_map = "MAP {" + ", ".join(f"'{k}': '{v} '" for k, v in _LOGRADOURO_ABBREVS.items()) + "}"
    prefixos = set(_LOGRADOURO_ABBREVS) | set(_LOGRADOURO_ABBREVS.values())
    tipo_prefix_pattern = (
        r"^(?:"
        + "|".join(re.escape(p) for p in sorted(prefixos, key=lambda p: (-len(p), p)))
        + r")\.?\s+"
    )
    has_lookup = _has_lookup_table(con, "lookup_municipios")
    municipio_name_sql = "mun.descricao" if has_lookup else "NULL::VARCHAR"
    municipio_join_sql = (
        "LEFT JOIN lookup_municipios mun ON mun.codigo = est.municipio" if has_lookup else ""
    )
    con.execute(
        rf"""
        COPY (
            WITH _base AS (
                SELECT
                    est.uf,
                    est.municipio AS municipio_codigo,
                    {municipio_name_sql} AS municipio_nome,
                    UPPER(strip_accents(TRIM(
                        regexp_replace(
                            CASE
                                WHEN est.tipo_logradouro IS NULL
                                  OR TRIM(est.tipo_logradouro) = ''
                                  OR regexp_matches(
                                      UPPER(strip_accents(TRIM(est.logradouro))),
                                      '{tipo_prefix_pattern}'
                                  )
                                THEN est.logradouro
                                ELSE TRIM(est.tipo_logradouro) || ' ' || est.logradouro
                            END,
                            '\s+', ' ', 'g'
                        )
                    ))) AS _logr,
                    est.numero,
                    est.cep,
                    est.bairro,
                    est.cnpj_basico || est.cnpj_ordem || est.cnpj_dv AS cnpj
                FROM estabelecimento est
                {municipio_join_sql}
                WHERE est.logradouro IS NOT NULL AND est.logradouro <> ''
                  AND est.uf IS NOT NULL AND est.uf <> ''
            )
            SELECT
                uf,
                municipio_codigo,
                municipio_nome,
                COALESCE(
                    {abbrev_map}[regexp_extract(_logr, '^([A-Z]+)\.?\s+', 1)]
                    || regexp_replace(_logr, '^[A-Z]+\.?\s+', ''),
                    _logr
                ) AS logradouro_normalizado,
                numero,
                cep,
                bairro,
                cnpj
            FROM _base
            ORDER BY uf, municipio_codigo, logradouro_normalizado, TRY_CAST(numero AS INTEGER), numero
        ) TO '{output_path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)
        """
    )


def write_pessoas_parquet(
    con: duckdb.DuckDBPyConnection,
    output_path: Path,
) -> None:
    """Produz `pessoas.parquet`: reverse lookup PF autocontido por pessoa.

    Grain: (cpf_mascarado, nome_normalizado, faixa_etaria, cnpj_base, papel).
    `qualificacao_descricao` é denormalizada do lookup pequeno para evitar join
    de interpretação/renderização; o lookup parquet permanece projeção auxiliar.
    faixa_etaria é NULL para representantes porque a RFB não publica o campo.
    data_entrada_sociedade permanece em socios.parquet. Ver ADR 0024.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    log.info("    writing pessoas.parquet...")
    has_lookup = _has_lookup_table(con, "lookup_qualificacoes")
    socio_description_sql = "q.descricao" if has_lookup else "NULL::VARCHAR"
    socio_join_sql = (
        "LEFT JOIN lookup_qualificacoes q ON q.codigo = soc.qualificacao_socio"
        if has_lookup
        else ""
    )
    representante_description_sql = "q.descricao" if has_lookup else "NULL::VARCHAR"
    representante_join_sql = (
        "LEFT JOIN lookup_qualificacoes q ON q.codigo = soc.qualificacao_representante_legal"
        if has_lookup
        else ""
    )
    con.execute(
        f"""
        COPY (
            SELECT
                soc.cnpj_cpf_socio                                      AS cpf_mascarado,
                UPPER(strip_accents(TRIM(soc.nome_socio_razao_social)))  AS nome_normalizado,
                soc.nome_socio_razao_social                             AS nome_original,
                'socio_pf'                                              AS papel,
                soc.cnpj_basico                                         AS cnpj_base,
                soc.qualificacao_socio                                  AS qualificacao_codigo,
                {socio_description_sql}                                  AS qualificacao_descricao,
                soc.faixa_etaria
            FROM socio soc
            {socio_join_sql}
            WHERE soc.identificador_socio = '2'
              AND soc.cnpj_cpf_socio IS NOT NULL AND soc.cnpj_cpf_socio <> ''
            UNION ALL
            SELECT DISTINCT
                soc.representante_legal                                 AS cpf_mascarado,
                UPPER(strip_accents(TRIM(soc.nome_representante_legal))) AS nome_normalizado,
                soc.nome_representante_legal                            AS nome_original,
                'representante'                                         AS papel,
                soc.cnpj_basico                                         AS cnpj_base,
                soc.qualificacao_representante_legal                    AS qualificacao_codigo,
                {representante_description_sql}                          AS qualificacao_descricao,
                NULL                                                    AS faixa_etaria
            FROM socio soc
            {representante_join_sql}
            WHERE soc.representante_legal IS NOT NULL AND soc.representante_legal <> ''
            ORDER BY cpf_mascarado, nome_normalizado
        ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)
        """,
        [str(output_path)],
    )


def write_raizes_parquet(
    con: duckdb.DuckDBPyConnection,
    output_path: Path,
) -> None:
    """Produz `raizes.parquet`: uma linha por cnpj_base com agregados.

    Requer que `load_main_tables_into_duckdb` e os lookups já estejam carregados em `con`.
    Ver ADR 0008 e schema `web/src/schemas/v1/raiz.ts`.

    Nota: o pipeline principal (transform_snapshot) usa write_raizes_parquet_from_cnpjs,
    que deriva raizes.parquet do cnpjs.parquet já escrito sem precisar das tabelas brutas.
    Esta função permanece para uso standalone e testes de referência.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)

    # W1.6 (docs/perf-plan-2026-05.md §1.6): project estabelecimento down
    # to only the columns raizes needs *before* the aggregations run.
    # The wide table has 29 VARCHAR columns; raizes only ever reads 8 of
    # them. DuckDB's column store + projection-pushdown already reads the
    # narrow set per-scan, but each scan re-pulls from the underlying
    # column store and competes for buffer-pool slots with the other
    # columns kept warm by `cnpjs.parquet`'s upstream write. Materializing
    # the slim projection once reduces that pressure by ~3.5× during the
    # raizes phase. Released after the temp aggregates are built.
    log.info("    materializing estabelecimento_slim (8 cols of 29)...")
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _estabelecimento_slim AS
        SELECT
            cnpj_basico,
            cnpj_ordem,
            identificador_matriz_filial,
            situacao_cadastral,
            data_inicio_atividade,
            cnae_fiscal_principal,
            uf,
            municipio
        FROM estabelecimento
    """)

    # W1.1 (docs/perf-plan-2026-05.md §1.1): pre-dedup before list().
    # The previous shape used LIST(DISTINCT est.uf) and
    # LIST(DISTINCT est.cnae_fiscal_principal) inside _raizes_agg, but
    # DuckDB's hash-aggregate cannot spill the per-group hash-set state
    # that DISTINCT-inside-LIST builds — with ~50M cnpj_basico groups
    # and a few distinct UFs each, the in-memory state grew unbounded
    # and OOM'd at 5.5 GiB (PR #24, run 25522678418), even after PR #24
    # split the aggregation into a temp table.
    #
    # Replacing with two-step pre-dedup (SELECT DISTINCT → flat list())
    # uses regular GROUP BYs that DuckDB *can* spill cleanly. Each step
    # is a vanilla aggregate; peak memory drops to ~2 GiB for the
    # 60M-row → 50M-group reduction. See plan §1.1 for the full
    # rationale and an explanation of why splitting alone wasn't
    # sufficient.
    log.info("    materializing _ufs / _cnaes pre-dedup tables...")
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _ufs AS
        SELECT DISTINCT cnpj_basico, uf FROM _estabelecimento_slim
        WHERE uf IS NOT NULL AND uf <> ''
    """)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _ufs_agg AS
        SELECT cnpj_basico, list(uf) AS ufs_atuacao
        FROM _ufs GROUP BY cnpj_basico
    """)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _cnaes_principais AS
        SELECT DISTINCT cnpj_basico, cnae_fiscal_principal FROM _estabelecimento_slim
        WHERE cnae_fiscal_principal IS NOT NULL AND cnae_fiscal_principal <> ''
    """)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _cnaes_principais_agg AS
        SELECT cnpj_basico, list(cnae_fiscal_principal) AS cnaes_principais_distintos
        FROM _cnaes_principais GROUP BY cnpj_basico
    """)

    log.info("    materializing raizes_agg (counts only — list aggs split off)...")
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _raizes_agg AS
        SELECT
            est.cnpj_basico AS cnpj_base,
            COUNT(*)::INTEGER AS qtd_estabelecimentos,
            COUNT(*) FILTER (WHERE est.situacao_cadastral = '02')::INTEGER
                AS qtd_estabelecimentos_ativos
        FROM _estabelecimento_slim est
        GROUP BY est.cnpj_basico
    """)
    log.info("    materializing raizes_matriz...")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _raizes_matriz AS
        SELECT
            est.cnpj_basico,
            {_date_expr("est.data_inicio_atividade")} AS data_inicio_atividade_matriz,
            est.uf AS uf_matriz,
            est.municipio AS municipio_matriz_codigo,
            est.cnae_fiscal_principal AS cnae_principal_matriz_codigo
        FROM _estabelecimento_slim est
        WHERE est.identificador_matriz_filial = '1'
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY est.cnpj_basico ORDER BY est.cnpj_ordem
        ) = 1
    """)
    # Slim projection no longer needed once both aggregates are built.
    con.execute("DROP TABLE IF EXISTS _estabelecimento_slim")

    log.info("    joining + writing raizes.parquet...")
    con.execute(
        f"""
        COPY (
            SELECT
                emp.cnpj_basico AS cnpj_base,
                emp.razao_social,
                UPPER(strip_accents(emp.razao_social)) AS razao_social_normalizada,
                emp.natureza_juridica AS natureza_juridica_codigo,
                COALESCE(nj.descricao, '') AS natureza_juridica_descricao,
                {_CAPITAL_SOCIAL_EXPR} AS capital_social,
                emp.porte_empresa,
                emp.ente_federativo_responsavel,
                COALESCE(agg.qtd_estabelecimentos, 0) AS qtd_estabelecimentos,
                COALESCE(agg.qtd_estabelecimentos_ativos, 0) AS qtd_estabelecimentos_ativos,
                COALESCE(ufs.ufs_atuacao, []) AS ufs_atuacao,
                COALESCE(cnae_agg.cnaes_principais_distintos, []) AS cnaes_principais_distintos,
                matriz.data_inicio_atividade_matriz,
                matriz.uf_matriz,
                matriz.municipio_matriz_codigo,
                COALESCE(mn.descricao, '') AS municipio_matriz_nome,
                matriz.cnae_principal_matriz_codigo,
                COALESCE(cn.descricao, '') AS cnae_principal_matriz_descricao
            FROM empresa emp
            LEFT JOIN _raizes_agg agg ON agg.cnpj_base = emp.cnpj_basico
            LEFT JOIN _ufs_agg ufs ON ufs.cnpj_basico = emp.cnpj_basico
            LEFT JOIN _cnaes_principais_agg cnae_agg ON cnae_agg.cnpj_basico = emp.cnpj_basico
            LEFT JOIN _raizes_matriz matriz ON matriz.cnpj_basico = emp.cnpj_basico
            LEFT JOIN lookup_naturezas nj ON nj.codigo = emp.natureza_juridica
            LEFT JOIN lookup_municipios mn ON mn.codigo = matriz.municipio_matriz_codigo
            LEFT JOIN lookup_cnaes cn ON cn.codigo = matriz.cnae_principal_matriz_codigo
            -- ORDER BY razao_social_normalizada omitted: forced sort over
            -- ~50M rows alongside the LIST_DISTINCT aggs in the `agg`
            -- CTE OOM'd raizes write (PR #24, run 25520136856 hit
            -- 4.6 GiB / 4.6 GiB memory cap right after cnpjs.parquet
            -- finished). Autocomplete on razao_social can still scan
            -- via row-group bloom on cnpj_base + a sequential filter;
            -- range queries on the normalized name lose pruning, but
            -- typing-prefix queries (the dominant autocomplete pattern)
            -- still work via early-stop. Revisit after bootstrap lands.
        ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)
        """,
        [str(output_path)],
    )
    # Free the temp tables now that raizes.parquet is on disk.
    for tbl in (
        "_raizes_agg",
        "_raizes_matriz",
        "_ufs",
        "_ufs_agg",
        "_cnaes_principais",
        "_cnaes_principais_agg",
    ):
        con.execute(f"DROP TABLE IF EXISTS {tbl}")


def _socios_select_sql(con: duckdb.DuckDBPyConnection) -> str:
    """Compila o SELECT de `socios.parquet` a partir de uma expressão Ibis.

    A tabela `socio` (bruta RFB) + `lookup_qualificacoes`/`lookup_paises` viram
    a expressão denormalizada de `socios.parquet` via Ibis, compilada para SQL
    DuckDB. Mesmo padrão de `write_lookup_parquets` (ADR 0017): a *query* é Ibis,
    o *writer* (`COPY ... PARQUET` com compressão/row-group) fica em SQL bruto.

    A expressão é ETL-local de propósito: ela lê o schema RFB bruto (`socio`),
    que `ficha-py` deliberadamente não conhece — `ficha-py` só fala o shape
    *publicado* (`socios`). Ver o comentário de fronteira em `ficha_py.tables`.
    Equivalência bit-a-bit com o SQL manual anterior verificada em fixtures com
    casos de borda (datas vazias/'0', códigos de lookup ausentes, PF/PJ/
    estrangeiro).
    """
    import ibis

    icon = ibis.duckdb.from_connection(con)
    soc = icon.table("socio")
    qual = icon.table("lookup_qualificacoes")
    pais = icon.table("lookup_paises")
    # Renomeia as colunas dos lookups pra evitar colisão de nome nos LEFT JOINs
    # (qualificacoes entra duas vezes: sócio e representante legal).
    qs = qual.rename(qs_codigo="codigo", qs_descricao="descricao")
    qr = qual.rename(qr_codigo="codigo", qr_descricao="descricao")
    ps = pais.rename(ps_codigo="codigo", ps_descricao="descricao")

    def _date(col):  # YYYYMMDD → YYYY-MM-DD; vazio/'0'/NULL → NULL. Igual a _date_expr.
        return ibis.cases(
            (col.isnull() | (col == "") | (col == "0"), ibis.null("string")),
            else_=col.substr(0, 4) + "-" + col.substr(4, 2) + "-" + col.substr(6, 2),
        )

    ist = soc.identificador_socio
    joined = (
        soc.left_join(qs, soc.qualificacao_socio == qs.qs_codigo)
        .left_join(qr, soc.qualificacao_representante_legal == qr.qr_codigo)
        .left_join(ps, soc.pais == ps.ps_codigo)
    )
    expr = joined.select(
        cnpj_base=soc.cnpj_basico,
        tipo=ist,
        tipo_descricao=ibis.cases(
            (ist == "1", "PJ"), (ist == "2", "PF"), (ist == "3", "estrangeiro"), else_=""
        ),
        nome_socio_razao_social=soc.nome_socio_razao_social,
        cpf_mascarado=ibis.cases((ist == "2", soc.cnpj_cpf_socio), else_=ibis.null("string")),
        cnpj_socio=ibis.cases((ist == "1", soc.cnpj_cpf_socio), else_=ibis.null("string")),
        qualificacao_codigo=soc.qualificacao_socio,
        qualificacao_descricao=qs.qs_descricao.coalesce(""),
        data_entrada_sociedade=_date(soc.data_entrada_sociedade),
        pais_codigo=soc.pais,
        pais_nome=ps.ps_descricao.coalesce(""),
        representante_legal_cpf=soc.representante_legal,
        representante_legal_nome=soc.nome_representante_legal,
        representante_legal_qualificacao_codigo=soc.qualificacao_representante_legal,
        representante_legal_qualificacao_descricao=qr.qr_descricao.coalesce(""),
        faixa_etaria=soc.faixa_etaria,
    )
    return ibis.to_sql(expr, dialect="duckdb")


def write_socios_parquet(
    con: duckdb.DuckDBPyConnection,
    output_path: Path,
) -> None:
    """Produz `socios.parquet`: PF + PJ + estrangeiro com flag tipo.

    Requer que `load_main_tables_into_duckdb` e os lookups já estejam carregados em `con`.
    Ver ADR 0008 e schema `web/src/schemas/v1/socio.ts`.

    A query vem de `_socios_select_sql` (Ibis → SQL, ADR 0017); o writer fica
    em SQL bruto. ORDER BY cnpj_base é omitido de propósito: o bloom filter em
    cnpj_base resolve "sócios de X" independente da ordem física, e ordenar
    aqui reintroduz o mesmo padrão de OOM que atingiu cnpjs/raizes na PR #24.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    con.execute(
        f"COPY ({_socios_select_sql(con)}) "
        "TO ? (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)",
        [str(output_path)],
    )


def _record_parquet_output(
    con: duckdb.DuckDBPyConnection,
    handle: metrics_mod.StageHandle,
    path: Path,
    *,
    codec: str | None = None,
    row_group_size: int | None = None,
) -> None:
    """Preenche bytes/linhas escritas no handle de métricas após um COPY TO PARQUET.

    `COUNT(*)` sobre um parquet recém-escrito é praticamente grátis no
    DuckDB: cada row-group carrega sua própria contagem no footer, então a
    query soma metadados sem decodificar nenhuma coluna. Verificado
    manualmente contra os parquets deste pipeline (dezenas de milhões de
    linhas) -- tempo indistinguível do overhead de abrir o arquivo. Por
    isso essa medição roda sempre, sem feature flag nem custo perceptível
    somado ao write que já aconteceu.

    `codec`/`row_group_size`: constantes literais do próprio `COPY TO
    PARQUET` do writer chamador (ex.: "ZSTD"/200000). RFC 0001 §16 pede
    esses dois campos; não há como descobri-los de volta a partir do
    parquet sem reabrir o footer com uma lib de baixo nível, então o
    chamador simplesmente repassa o que ele mesmo escreveu no COPY.
    Guardados em `handle.extra` (não campos próprios de `StageMetrics`)
    porque são metadados do WRITER, não do estágio, e podem variar por
    writer -- `write_lookup_parquets` usa ROW_GROUP_SIZE 100000, por
    exemplo, contra o 200000 de todo o resto que passa por esta função.

    Falha de LEITURA aqui (stat ou COUNT) NUNCA pode derrubar o pipeline:
    o parquet já foi escrito com sucesso ANTES desta função rodar. Um
    `OSError` (disco cheio bem na hora do stat, arquivo removido por outro
    processo) ou `duckdb.Error` (corrupção transitória na leitura, conexão
    fechada) vira `log.warning` e deixa `bytes_written`/`rows_written`
    como `None` -- nunca um valor incorreto, e o output de produção já
    escrito permanece intocado. Mesmo princípio de `write_json`:
    observabilidade nunca é motivo pra falhar um pipeline que já produziu
    dados corretos.
    """
    if codec is not None:
        handle.extra["codec"] = codec
    if row_group_size is not None:
        handle.extra["row_group_size"] = row_group_size
    try:
        # Variáveis locais primeiro -- ou os dois campos são atribuídos, ou
        # nenhum (nunca um bytes_written "real" ao lado de um rows_written
        # None por causa de uma falha a meio caminho).
        bytes_written = path.stat().st_size
        rows_written = con.execute(f"SELECT COUNT(*) FROM read_parquet('{path}')").fetchone()[0]
    except (OSError, duckdb.Error) as exc:
        log.warning(
            "metrics: falha ao medir %s após escrita bem-sucedida: %s -- "
            "bytes_written/rows_written ficam None (output de produção intacto)",
            path,
            exc,
        )
        return
    handle.bytes_written = bytes_written
    handle.rows_written = rows_written


def transform_snapshot(
    month: str,
    *,
    cache_dir: Path,
    output_dir: Path,
    chain: fetcher_mod.ChainedFetcher | None = None,
    schema_version: str = "1.0.0",
    skip_unimplemented: bool = True,
    verify: bool = False,
    verify_sample_size: int = 100,
    reject_empty_estabelecimentos: bool = False,
    progress: Progress | None = None,
    cohort: RawCohort | None = None,
    admission_mode: str = "a",
) -> None:
    """Orquestrador: resolve → extract → load → write outputs.

    Se `verify=True`, roda `assert_roundtrip` após escrever `cnpjs.parquet`
    como gate de qualidade (ADR 0009): falha se campos amostrados do
    Parquet não baterem com os dados originais já carregados no DuckDB.

    `admission_mode`: A remains the default; B is an explicit offline pilot.
    B isolates extraction attempts, not simultaneous transforms sharing a DB/output.

    `progress`: barra de progresso já iniciada (rich) pra reusar entre
    `_cmd_run`'s outer stages e as 4 fases internas; se omitido, cria (e
    fecha) a sua própria.
    """
    if not is_valid_month(month):
        raise ValueError(f"month must be YYYY-MM, got {month!r}")

    if admission_mode not in ("a", "b"):
        raise ValueError(f"unknown ZIP admission mode: {admission_mode!r}")
    if cohort is not None:
        if cohort.month != month or chain is not None:
            raise ValueError("cohort requires matching month and no fetcher chain")
    else:
        chain = chain or fetcher_mod.default_chain(month, cache_dir=cache_dir)
    extract_dir = cache_dir / month / "extracted"
    scratch = None

    # Fase 0 (RFC 0001 §16/19): baseline de observabilidade -- SEM mudança
    # de comportamento nos dados produzidos. `recorder` só mede; nada aqui
    # decide ordem de estágios, PRAGMAs ou conteúdo dos parquets.
    recorder = metrics_mod.MetricsRecorder(
        month=month, schema_version=schema_version, filesystem_path=cache_dir
    )

    owns_progress = progress is None
    progress = progress or make_progress()
    if owns_progress:
        progress.start()
    # 3 macro checkpoints, independent of the internal "PHASE X/4" log
    # labels below (phase 4 there is a verify sub-step nested inside 3,
    # not a fourth top-level stage).
    phase_task = progress.add_task("transform: extract", total=3)

    con: duckdb.DuckDBPyConnection | None = None
    db_path = cache_dir / month / "transform.duckdb"
    try:
        # A pinned cohort and B both require attempt-owned CSVs.
        if cohort is not None or admission_mode == "b":
            extract_dir.parent.mkdir(parents=True, exist_ok=True)
            scratch = tempfile.TemporaryDirectory(
                prefix=f"extracted-{admission_mode}-", dir=extract_dir.parent
            )
            extract_dir = Path(scratch.name)
        t_total = time.monotonic()
        log.info("=== PHASE 1/4: extract 37 ZIPs for %s ===", month)
        t0 = time.monotonic()
        with recorder.stage("extract", workdir=extract_dir) as _mh_extract:
            extracted = extract_all(
                month,
                chain,
                extract_dir,
                progress=progress,
                reject_empty_estabelecimentos=reject_empty_estabelecimentos,
                admission_mode=admission_mode,
                **({"cohort": cohort} if cohort is not None else {}),
            )
            _mh_extract.bytes_read = sum(
                ef.csv_path.stat().st_size for ef in extracted if ef.csv_path.exists()
            )
            _mh_extract.files_read = len(extracted)
        log.info("=== PHASE 1/4 done in %.0fs ===", time.monotonic() - t0)
        progress.update(phase_task, description="transform: load into DuckDB", advance=1)

        output_dir.mkdir(parents=True, exist_ok=True)

        # Usa arquivo temporário em vez de in-memory para suportar o dataset real
        # da RFB (~60 M linhas) sem estourar RAM.
        db_path.parent.mkdir(parents=True, exist_ok=True)
        log.info("=== PHASE 2/4: load into DuckDB (%s) ===", db_path)
        t0 = time.monotonic()
        con = duckdb.connect(str(db_path))
        # Cap memory and force on-disk spill. Sized at runtime via
        # `pick_memory_limit_gb()` — reads /proc/meminfo, reserves
        # _OS_HEADROOM_GB for OS + runner agent + Python heap + tee buffer
        # + DuckDB brief overshoots, and never exceeds _MEMORY_FRACTION of
        # total. On the 16 GB GH free-tier runner this picks ~10 GB (was
        # hard-coded to that until 2026-05). Self-hosted bigger boxes auto
        # scale up; override via FICHA_MEMORY_LIMIT_GB env. Explicit limit +
        # dedicated temp dir on the same partition as db_path makes spill
        # behavior predictable. Original 6 GB tuning was for legacy 7 GB
        # tier (PR #24, run 25514278003); per Kilo Code Review on PR #27,
        # 12 GB on a 16 GB runner trimmed the safety margin too thin.
        _mem_gb = pick_memory_limit_gb()
        con.execute(f"PRAGMA memory_limit='{_mem_gb}GB'")
        con.execute(f"PRAGMA temp_directory='{db_path.parent / 'duckdb_tmp'}'")
        # Reduce per-query memory pressure during the big JOIN at phase 3.
        # DuckDB's default preserves input ordering, which buffers more in
        # memory; we sort by `cnpj` at write time anyway, so insertion order
        # of intermediates doesn't matter. Saves ~30% on temp spill size.
        con.execute("PRAGMA preserve_insertion_order=false")
        # Reduce parallelism. Each thread holds its own working set during
        # the 70M x 67M VARCHAR-keyed hash join in write_cnpjs_parquet --
        # 4 threads (default) blew through 70 GB of temp spill (run
        # 25518175202). Cutting to 1 sacrifices wall time for peak memory:
        # cnpjs took 32 min with threads=2 in run 25522678418, so threads=1
        # bumps that to ~60 min, fitting in the 350 min runner budget.
        # threads=1 also helps raizes' LIST_DISTINCT(LIST(...)) GROUP BY
        # avoid the 5.5 GB OOM that bit run 25522678418.
        _threads = pick_threads()
        con.execute(f"PRAGMA threads={_threads}")
        recorder.capture_pragmas(con)
        _duckdb_tmp_dir = db_path.parent / "duckdb_tmp"
        # Lookups primeiro (necessárias pros JOINs dos parquets)
        with recorder.stage("lookups") as _mh_lookups:
            _lookup_rows = 0
            _lookup_files = 0
            for ef in extracted:
                if ef.kind in _LOOKUP_KINDS:
                    load_lookup_into_duckdb(con, ef.kind, ef.csv_path)
                    log.info("  lookup '%s' loaded", ef.kind)
                    _lookup_rows += con.execute(
                        f"SELECT COUNT(*) FROM lookup_{ef.kind}"
                    ).fetchone()[0]
                    _lookup_files += 1
            _mh_lookups.rows_written = _lookup_rows
            _mh_lookups.files_read = _lookup_files

        # Tabelas grandes
        with recorder.stage(
            "load_duckdb", duckdb_tmp_dir=_duckdb_tmp_dir, workdir=extract_dir
        ) as _mh_load:
            _mh_load.duplicate_rows = load_main_tables_into_duckdb(con, extracted)
            _mh_load.rows_written = sum(
                con.execute(f"SELECT COUNT(*) FROM {t.name}").fetchone()[0]
                for t in registry.MAIN_TABLES
            )
            _mh_load.files_read = sum(1 for ef in extracted if ef.kind not in _LOOKUP_KINDS)
        log.info("=== PHASE 2/4 done in %.0fs ===", time.monotonic() - t0)
        progress.update(phase_task, description="transform: write parquets", advance=1)

        # Collect estabelecimento CSV paths for the chunked cnpjs write.
        # These must be gathered before any CSV deletion below.
        estabelecimento_csv_paths = [
            ef.csv_path for ef in extracted if ef.kind == "estabelecimentos"
        ]

        # Reclaim non-estabelecimento CSV disk before phase 3. Extracted CSVs
        # are loaded into transform.duckdb; keeping them alongside DuckDB's temp
        # spill exhausts the runner's ~70 GiB filesystem (PR #24, run 25517197692:
        # OOM "70.8 GiB/70.8 GiB used" while writing cnpjs.parquet).
        #
        # Chunk-per-ZIP pivot: estabelecimento CSVs are kept on disk so that
        # write_cnpjs_parquet_chunked can load them one at a time. Only
        # non-estabelecimento dirs (empresa, socios, simples, lookups) are
        # removed here. The estabelecimentos/ subdir is cleaned up after
        # write_cnpjs_parquet_chunked completes.
        #
        # Raw ZIP cleanup is opt-in via env var: the bootstrap workflow
        # (one-shot, space-constrained) sets FICHA_DROP_ZIPS_AFTER_LOAD=1 to
        # claim ~7 GB of additional spill headroom, while the monthly cron
        # leaves it unset so its `actions/cache` step finds the ZIPs at
        # post-job and persists them for the next run's cache hit.
        import os
        import shutil

        if extract_dir.exists():
            _kept_size = 0.0
            _freed_size = 0.0
            for _subdir in extract_dir.iterdir():
                if _subdir.is_dir() and _subdir.name == "estabelecimentos":
                    _kept_size += sum(
                        p.stat().st_size for p in _subdir.rglob("*") if p.is_file()
                    ) / (1024**3)
                    continue
                if _subdir.is_dir():
                    _freed_size += sum(
                        p.stat().st_size for p in _subdir.rglob("*") if p.is_file()
                    ) / (1024**3)
                    shutil.rmtree(_subdir)
                elif _subdir.is_file():
                    _freed_size += _subdir.stat().st_size / (1024**3)
                    _subdir.unlink()
            log.info(
                "freed %.1f GB non-estabelecimento CSVs; kept %.1f GB estabelecimento CSVs",
                _freed_size,
                _kept_size,
            )
        if cohort is None and os.environ.get("FICHA_DROP_ZIPS_AFTER_LOAD") == "1":
            zips_dir = cache_dir / month
            zip_size_gb = 0.0
            for zp in zips_dir.glob("*.zip"):
                zip_size_gb += zp.stat().st_size / (1024**3)
                zp.unlink()
            if zip_size_gb > 0:
                log.info(
                    "freed %.1f GB by removing raw ZIPs in %s (FICHA_DROP_ZIPS_AFTER_LOAD=1)",
                    zip_size_gb,
                    zips_dir,
                )

        write_lookups_json(
            con,
            output_dir / "lookups.json",
            schema_version=schema_version,
            snapshot_date=month,
        )
        log.info("wrote lookups.json")

        write_lookup_parquets(con, output_dir)
        log.info("wrote lookup parquets")

        log.info("=== PHASE 3/4: write parquets ===")
        t0 = time.monotonic()

        # --- Step 1: Write parquets that need the full estabelecimento table ---
        # cnpj_contatos, cnpj_cnaes, enderecos all read from the estabelecimento
        # table that is still loaded in DuckDB (loaded by load_main_tables_into_duckdb).
        post_write_drops_step1 = {
            "cnpj_contatos": (),
            "cnpj_cnaes": (),
            "enderecos": (),
        }
        for name, fn in (
            ("cnpj_contatos", write_cnpj_contatos_parquet),
            ("cnpj_cnaes", write_cnpj_cnaes_parquet),
            ("enderecos", write_enderecos_parquet),
        ):
            try:
                log.info("  writing %s.parquet...", name)
                tp = time.monotonic()
                with recorder.stage(name, workdir=output_dir) as _mh:
                    fn(con, output_dir / f"{name}.parquet")
                    _record_parquet_output(
                        con,
                        _mh,
                        output_dir / f"{name}.parquet",
                        codec="ZSTD",
                        row_group_size=200000,
                    )
                size_mb = (output_dir / f"{name}.parquet").stat().st_size / 1024 / 1024
                log.info(
                    "  wrote %s.parquet — %.1f MB in %.0fs",
                    name,
                    size_mb,
                    time.monotonic() - tp,
                )
                for tbl in post_write_drops_step1.get(name, ()):
                    con.execute(f"DROP TABLE IF EXISTS {tbl}")
                    log.info("  dropped table %s (no longer needed)", tbl)
            except NotImplementedError as exc:
                if skip_unimplemented:
                    log.warning("skipping %s.parquet: %s", name, exc)
                else:
                    raise

        # --- Step 2: Drop the estabelecimento table to free ~2 GB ---
        # cnpj_contatos / cnpj_cnaes / enderecos are done; the full table
        # is no longer needed. write_cnpjs_parquet_chunked will reload one
        # CSV at a time into a fresh `estabelecimento` table per chunk.
        con.execute("DROP TABLE IF EXISTS estabelecimento")
        log.info("  dropped table estabelecimento (~2 GB freed)")

        # --- Step 3: Chunk-per-ZIP cnpjs write ---
        # empresa + simples + lookups stay in DuckDB (~3 GB).
        # Each chunk loads one estabelecimento CSV (~2 GB) → JOIN → write → DROP.
        # Peak RAM: ~5 GB instead of ~70 GB.
        log.info("  writing cnpjs.parquet (chunked — %d CSVs)...", len(estabelecimento_csv_paths))
        tp = time.monotonic()
        with recorder.stage(
            "cnpjs_chunked", duckdb_tmp_dir=_duckdb_tmp_dir, workdir=output_dir
        ) as _mh_cnpjs:
            write_cnpjs_parquet_chunked(
                con,
                estabelecimento_csv_paths,
                output_dir / "cnpjs.parquet",
                on_chunk=_mh_cnpjs.chunks.append,
                disk_peaks_fn=_mh_cnpjs.disk_peaks_snapshot,
            )
            _record_parquet_output(
                con, _mh_cnpjs, output_dir / "cnpjs.parquet", codec="ZSTD", row_group_size=200000
            )
            _mh_cnpjs.bytes_read = sum(
                p.stat().st_size for p in estabelecimento_csv_paths if p.exists()
            )
            _mh_cnpjs.files_read = len(estabelecimento_csv_paths)
        size_mb = (output_dir / "cnpjs.parquet").stat().st_size / 1024 / 1024
        log.info("  wrote cnpjs.parquet — %.1f MB in %.0fs", size_mb, time.monotonic() - tp)

        # --- Step 3b: Roundtrip-equivalence verify (ADR 0009) ---
        # Must happen BEFORE deleting estabelecimento CSVs (step 4).
        if verify or reject_empty_estabelecimentos:
            cnpjs_parquet = output_dir / "cnpjs.parquet"
            if cnpjs_parquet.exists():
                log.info(
                    "=== PHASE 4/4: roundtrip-equivalence check (sample=%d) ===",
                    verify_sample_size,
                )
                t_verify = time.monotonic()
                # O reload de estabelecimento entra DENTRO do estágio medido de
                # propósito (finding do owner na PR #70): reler todos os CSVs de
                # estabelecimento pode levar minutos, inflar transform.duckdb e
                # gerar spill -- e só acontece por causa de verify=True. Medir só
                # o assert_roundtrip em si (como antes) reportava tempo/picos
                # artificialmente baixos pro estágio "roundtrip_verify", exatamente
                # o custo que a Fase 0 existe pra atribuir ao pipeline real.
                with recorder.stage(
                    "roundtrip_verify", duckdb_tmp_dir=_duckdb_tmp_dir, workdir=extract_dir
                ) as _mh_verify:
                    # Re-load estabelecimento from all CSVs so assert_roundtrip can
                    # compare against the original source rows. After write_cnpjs_parquet_chunked
                    # each chunk's table was dropped; we reload the full set here.
                    parsed_part_counts: dict[Path, int] = {}
                    if estabelecimento_csv_paths:
                        # Preserve the legacy reader signature for non-monthly
                        # paths, including instrumentation that wraps this call.
                        if reject_empty_estabelecimentos:
                            _create_table_from_csvs(
                                con,
                                "estabelecimento",
                                estabelecimento_csv_paths,
                                registry.main_table("estabelecimento").source,
                                per_file_counts=parsed_part_counts,
                            )
                        else:
                            _create_table_from_csvs(
                                con,
                                "estabelecimento",
                                estabelecimento_csv_paths,
                                registry.main_table("estabelecimento").source,
                            )
                    _mh_verify.bytes_read = sum(
                        p.stat().st_size for p in estabelecimento_csv_paths if p.exists()
                    )
                    _mh_verify.files_read = len(estabelecimento_csv_paths)
                    if verify:
                        assert_roundtrip(con, cnpjs_parquet, sample_size=verify_sample_size)
                    if reject_empty_estabelecimentos:
                        # Monthly-only exact multiset witness from the ten CSVs
                        # reloaded through the SAME DuckDB reader as the writer.
                        # This must run before source deletion and first raw PUT.
                        from .monthly_source_bag_gate import reconcile_loaded_source_keys

                        source_parts = [
                            (ef.zip_name, ef.csv_path)
                            for ef in extracted
                            if ef.kind == "estabelecimentos"
                        ]
                        reconcile_loaded_source_keys(
                            con,
                            month,
                            source_parts,
                            cnpjs_parquet,
                            output_dir.parent
                            / "evidence"
                            / "monthly-estabelecimento-source-bag.json",
                            parsed_part_counts,
                        )
                    _mh_verify.rows_read = min(
                        verify_sample_size,
                        con.execute("SELECT COUNT(*) FROM estabelecimento").fetchone()[0],
                    )
                con.execute("DROP TABLE IF EXISTS estabelecimento")
                log.info("=== PHASE 4/4 roundtrip OK in %.0fs ===", time.monotonic() - t_verify)

        # --- Step 4: Delete estabelecimento CSVs ---
        shutil.rmtree(extract_dir / "estabelecimentos", ignore_errors=True)
        log.info("  deleted estabelecimento CSVs")

        # --- Step 5: Write raizes from cnpjs.parquet (no tables needed) ---
        log.info("  writing raizes.parquet (from cnpjs.parquet)...")
        tp = time.monotonic()
        with recorder.stage(
            "raizes", duckdb_tmp_dir=_duckdb_tmp_dir, workdir=output_dir
        ) as _mh_raizes:
            write_raizes_parquet_from_cnpjs(
                con, output_dir / "cnpjs.parquet", output_dir / "raizes.parquet"
            )
            _record_parquet_output(
                con, _mh_raizes, output_dir / "raizes.parquet", codec="ZSTD", row_group_size=200000
            )
            _mh_raizes.bytes_read = (output_dir / "cnpjs.parquet").stat().st_size
        size_mb = (output_dir / "raizes.parquet").stat().st_size / 1024 / 1024
        log.info("  wrote raizes.parquet — %.1f MB in %.0fs", size_mb, time.monotonic() - tp)

        # --- Step 6: Write socios + pessoas (socio table still loaded) ---
        post_write_drops_step6 = {
            "socios": (),
            "pessoas": ("socio",),
        }
        for name, fn in (
            ("socios", write_socios_parquet),
            ("pessoas", write_pessoas_parquet),
        ):
            try:
                log.info("  writing %s.parquet...", name)
                tp = time.monotonic()
                with recorder.stage(name, workdir=output_dir) as _mh:
                    fn(con, output_dir / f"{name}.parquet")
                    _record_parquet_output(
                        con,
                        _mh,
                        output_dir / f"{name}.parquet",
                        codec="ZSTD",
                        row_group_size=200000,
                    )
                size_mb = (output_dir / f"{name}.parquet").stat().st_size / 1024 / 1024
                log.info(
                    "  wrote %s.parquet — %.1f MB in %.0fs",
                    name,
                    size_mb,
                    time.monotonic() - tp,
                )
                for tbl in post_write_drops_step6.get(name, ()):
                    con.execute(f"DROP TABLE IF EXISTS {tbl}")
                    log.info("  dropped table %s (no longer needed)", tbl)
            except NotImplementedError as exc:
                if skip_unimplemented:
                    log.warning("skipping %s.parquet: %s", name, exc)
                else:
                    raise

        log.info("=== PHASE 3/4 done in %.0fs ===", time.monotonic() - t0)
        progress.update(phase_task, description="transform: done", completed=3)

        log.info("transform_snapshot total: %.0fs", time.monotonic() - t_total)
    finally:
        try:
            recorder.write_json(cache_dir / month / "metrics" / "transform_metrics.json")
            if con is not None:
                con.close()
                db_path.unlink(missing_ok=True)
            if owns_progress:
                progress.stop()
        finally:
            if scratch is not None:
                scratch.cleanup()


# -----------------------------------------------------------------------------
# Roundtrip-equivalence (ADR 0009)
# -----------------------------------------------------------------------------


# Campos comparados na verificação. Subset "fácil" — pula campos computados
# (razao_social_normalizada, descricoes de lookup) que requerem reaplicar
# transformação. Pra esses, comparações de igualdade dos códigos de origem
# (cnae_principal_codigo, etc.) são proxy suficiente.
_ROUNDTRIP_FIELDS = (
    ("razao_social", "emp.razao_social"),
    ("uf", "est.uf"),
    ("cnae_principal_codigo", "est.cnae_fiscal_principal"),
    ("situacao_cadastral", "est.situacao_cadastral"),
    ("nome_fantasia", "est.nome_fantasia"),
    ("identificador_matriz_filial", "est.identificador_matriz_filial"),
    ("municipio_codigo", "est.municipio"),
)


class RoundtripError(AssertionError):
    """Falha do gate de roundtrip-equivalence (ADR 0009)."""


def assert_roundtrip(
    con: duckdb.DuckDBPyConnection,
    cnpjs_parquet: Path,
    *,
    sample_size: int = 100,
) -> None:
    """Sortea N CNPJs do estabelecimento original e compara com o Parquet.

    Falha (RoundtripError) se a contagem total não bater OU se algum dos
    campos `_ROUNDTRIP_FIELDS` divergir pra qualquer CNPJ amostrado.

    Pré-requisito: tabelas `estabelecimento` + `empresa` carregadas em `con`,
    e `cnpjs_parquet` já escrito.
    """
    # Contagem total
    expected_n = con.execute("SELECT COUNT(*) FROM estabelecimento").fetchone()[0]
    actual_n = con.execute(f"SELECT COUNT(*) FROM '{cnpjs_parquet}'").fetchone()[0]
    if expected_n != actual_n:
        raise RoundtripError(
            f"row count mismatch: estabelecimento has {expected_n}, cnpjs.parquet has {actual_n}"
        )

    if expected_n == 0:
        return  # nada pra amostrar

    # Sample N CNPJs and compare against the Parquet in ONE query.
    #
    # Antes: ORDER BY random() sobre os ~71M estabelecimentos (sort/materialize
    # global) + uma consulta ao Parquet por CNPJ amostrado (até 1000 lookups
    # individuais). Agora: reservoir sample de passe único e determinístico
    # (REPEATABLE → reprodutível entre runs) na tabela base, depois um único
    # LEFT JOIN contra o Parquet. Custo cai de "sort de 71M + N seeks" para
    # "um scan amostrado + um join de N linhas".
    n = min(sample_size, expected_n)
    aliases = [alias for alias, _ in _ROUNDTRIP_FIELDS]
    src_cols = ", ".join(f"src.{a} AS src_{a}" for a in aliases)
    pq_cols = ", ".join(f"pq.{a} AS pq_{a}" for a in aliases)
    sample_query = f"""
        WITH sampled_est AS (
            SELECT *
            FROM estabelecimento
            USING SAMPLE reservoir({n} ROWS) REPEATABLE(42)
        ),
        src AS (
            SELECT est.cnpj_basico || est.cnpj_ordem || est.cnpj_dv AS cnpj,
                   {", ".join(expr + " AS " + alias for alias, expr in _ROUNDTRIP_FIELDS)}
            FROM sampled_est est
            LEFT JOIN empresa emp ON emp.cnpj_basico = est.cnpj_basico
        )
        SELECT src.cnpj, pq.cnpj AS _pq_cnpj, {src_cols}, {pq_cols}
        FROM src
        LEFT JOIN read_parquet('{cnpjs_parquet}') pq ON pq.cnpj = src.cnpj
    """
    sampled = con.execute(sample_query).fetchall()

    # Layout das colunas: [cnpj, _pq_cnpj, src_<aliases...>, pq_<aliases...>].
    k = len(aliases)
    divergences: list[str] = []
    for row in sampled:
        cnpj = row[0]
        if row[1] is None:  # _pq_cnpj NULL → CNPJ ausente do Parquet
            divergences.append(f"{cnpj}: missing from parquet")
            continue
        for j, alias in enumerate(aliases):
            src_v = row[2 + j]
            pq_v = row[2 + k + j]
            if src_v != pq_v:
                divergences.append(f"{cnpj}.{alias}: source={src_v!r} parquet={pq_v!r}")

    if divergences:
        head = divergences[:10]
        more = len(divergences) - len(head)
        msg = "\n  ".join(head)
        if more:
            msg += f"\n  ... and {more} more"
        raise RoundtripError(f"roundtrip mismatch over {len(sampled)} sampled CNPJs:\n  {msg}")
