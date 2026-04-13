from __future__ import annotations

import csv
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Iterable, Union

CSV_DELIMITER = ";"
DATE_FORMATS = ("%d/%m/%Y", "%Y-%m-%d")


def _ensure_path(path: Union[str, Path]) -> Path:
    normalized = Path(path)
    normalized.parent.mkdir(parents=True, exist_ok=True)
    return normalized


def read_csv_rows(path: Union[str, Path]) -> tuple[list[dict[str, str]], list[str]]:
    with Path(path).open("r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.DictReader(csv_file, delimiter=CSV_DELIMITER)
        rows = list(reader)
        return rows, list(reader.fieldnames or [])


def write_csv_rows(
    path: Union[str, Path],
    fieldnames: list[str],
    rows: Iterable[dict[str, object]],
) -> str:
    output_path = _ensure_path(path)

    with output_path.open("w", encoding="utf-8", newline="") as csv_file:
        writer = csv.DictWriter(
            csv_file,
            fieldnames=fieldnames,
            delimiter=CSV_DELIMITER,
            extrasaction="ignore",
        )
        writer.writeheader()
        for row in rows:
            writer.writerow(row)

    return str(output_path)


def normalize_date(raw_value: str) -> str:
    clean_value = (raw_value or "").strip()

    for date_format in DATE_FORMATS:
        try:
            return datetime.strptime(clean_value, date_format).strftime("%d/%m/%Y")
        except ValueError:
            continue

    raise ValueError(f"Formato de data nao suportado: {raw_value!r}")


def normalize_execution_dates(input_path: Union[str, Path], output_path: Union[str, Path]) -> str:
    rows, fieldnames = read_csv_rows(input_path)

    for row in rows:
        row["data_execucao"] = normalize_date(row["data_execucao"])

    return write_csv_rows(output_path, fieldnames, rows)


def filter_empty_song_names(input_path: Union[str, Path], output_path: Union[str, Path]) -> dict[str, object]:
    rows, fieldnames = read_csv_rows(input_path)
    filtered_rows: list[dict[str, str]] = []
    discarded_count = 0

    for row in rows:
        if (row.get("nome_musica") or "").strip():
            filtered_rows.append(row)
        else:
            discarded_count += 1

    output_file = write_csv_rows(output_path, fieldnames, filtered_rows)
    return {
        "task3_path": output_file,
        "discarded_count": discarded_count,
        "processed_count": len(filtered_rows),
    }


def _normalize_genre_key(raw_value: object) -> str:
    text = str(raw_value).strip()
    return text.zfill(3) if text.isdigit() else text


def build_genre_lookup(
    genre_rows: Iterable[Union[dict[str, object], tuple[object, object]]]
) -> dict[str, str]:
    lookup: dict[str, str] = {}

    for row in genre_rows:
        if isinstance(row, dict):
            key = _normalize_genre_key(row["id_genero"])
            value = str(row["nome_genero"]).strip()
        else:
            key = _normalize_genre_key(row[0])
            value = str(row[1]).strip()

        lookup[key] = value

    return lookup


def enrich_with_genre_name(
    input_path: Union[str, Path],
    output_path: Union[str, Path],
    genre_rows: Iterable[Union[dict[str, object], tuple[object, object]]],
) -> str:
    rows, fieldnames = read_csv_rows(input_path)
    genre_lookup = build_genre_lookup(genre_rows)

    if "nome_genero" not in fieldnames:
        output_fields: list[str] = []
        for field in fieldnames:
            output_fields.append(field)
            if field == "id_genero":
                output_fields.append("nome_genero")
    else:
        output_fields = fieldnames

    enriched_rows: list[dict[str, str]] = []

    for row in rows:
        genre_key = _normalize_genre_key(row["id_genero"])
        if genre_key not in genre_lookup:
            raise ValueError(f"Genero {genre_key!r} nao encontrado na tabela genero_musical")

        enriched_row = dict(row)
        enriched_row["nome_genero"] = genre_lookup[genre_key]
        enriched_rows.append(enriched_row)

    return write_csv_rows(output_path, output_fields, enriched_rows)


def create_average_rating_file(input_path: Union[str, Path], output_path: Union[str, Path]) -> str:
    rows, _ = read_csv_rows(input_path)
    grouped: dict[str, dict[str, float]] = defaultdict(lambda: {"total": 0.0, "count": 0.0})

    for row in rows:
        song_name = (row.get("nome_musica") or "").strip()
        if not song_name:
            continue

        grouped[song_name]["total"] += float(row["nota"])
        grouped[song_name]["count"] += 1.0

    output_rows = [
        {
            "nome_musica": song_name,
            "media_avaliacao": f"{values['total'] / values['count']:.2f}",
        }
        for song_name, values in grouped.items()
    ]
    output_rows.sort(key=lambda row: (-float(row["media_avaliacao"]), row["nome_musica"]))

    return write_csv_rows(output_path, ["nome_musica", "media_avaliacao"], output_rows)


def create_total_by_artist_file(input_path: Union[str, Path], output_path: Union[str, Path]) -> str:
    rows, _ = read_csv_rows(input_path)
    grouped: dict[str, int] = defaultdict(int)

    for row in rows:
        artist_name = (row.get("nome_artista") or "").strip()
        if not artist_name:
            continue
        grouped[artist_name] += 1

    output_rows = [
        {"nome_artista": artist_name, "total_musicas_ouvidas": total}
        for artist_name, total in grouped.items()
    ]
    output_rows.sort(key=lambda row: (-int(row["total_musicas_ouvidas"]), row["nome_artista"]))

    return write_csv_rows(
        output_path,
        ["nome_artista", "total_musicas_ouvidas"],
        output_rows,
    )


def sql_result_to_dicts(cursor) -> list[dict[str, object]]:
    columns = [description[0] for description in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]
