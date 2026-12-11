import json
import os
from datetime import datetime
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel
import psycopg
from psycopg.rows import dict_row

app = FastAPI(root_path="/api")

DATABASE_URL = os.environ["DATABASE_URL"]
TELEMETRY_API_KEY = os.environ.get("TELEMETRY_API_KEY", "")
CRON_SECRET = os.environ.get("CRON_SECRET", "")


class TelemetryPayload(BaseModel):
    temp: float
    brilho: int = 0
    autoLuz: bool = True
    luzLigada: bool = True
    filtro: bool = True
    co2: bool = False
    aquecedor: bool = False
    chiller: bool = False
    cena: int = 0
    chaves: list[int] = [1, 1, 1, 1]


def get_conn():
    return psycopg.connect(DATABASE_URL, row_factory=dict_row)


@app.get("/health")
def health():
    return {"ok": True}


@app.post("/telemetry", status_code=201)
def post_telemetry(
    payload: TelemetryPayload,
    x_api_key: str | None = Header(default=None),
):
    if TELEMETRY_API_KEY and x_api_key != TELEMETRY_API_KEY:
        raise HTTPException(status_code=401, detail="Não autorizado")

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO telemetry (
                    temp, brilho, auto_luz, luz_ligada,
                    filtro, co2, aquecedor, chiller, cena, chaves
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                RETURNING id, recorded_at
                """,
                (
                    payload.temp,
                    payload.brilho,
                    payload.autoLuz,
                    payload.luzLigada,
                    payload.filtro,
                    payload.co2,
                    payload.aquecedor,
                    payload.chiller,
                    payload.cena,
                    json.dumps(payload.chaves),
                ),
            )
            row = cur.fetchone()
        conn.commit()

    return {
        "ok": True,
        "id": row["id"],
        "recorded_at": row["recorded_at"].isoformat(),
    }


@app.get("/telemetry/latest")
def get_latest():
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    recorded_at,
                    temp,
                    brilho,
                    auto_luz AS "autoLuz",
                    luz_ligada AS "luzLigada",
                    filtro,
                    co2,
                    aquecedor,
                    chiller,
                    cena,
                    chaves
                FROM telemetry
                ORDER BY recorded_at DESC
                LIMIT 1
                """
            )
            row = cur.fetchone()

    if not row:
        return {"data": None}

    return {
        **row,
        "recorded_at": row["recorded_at"].isoformat()
        if isinstance(row["recorded_at"], datetime)
        else row["recorded_at"],
    }


@app.post("/telemetry/prune")
def prune_telemetry(authorization: str | None = Header(default=None)):
    if CRON_SECRET and authorization != f"Bearer {CRON_SECRET}":
        raise HTTPException(status_code=401, detail="Não autorizado")

    queries = [
        # Entre 12h e 24h: mantém 1 por janela de 120s (2 min)
        """
        DELETE FROM telemetry t
        WHERE t.recorded_at < NOW() - INTERVAL '12 hours'
          AND t.recorded_at >= NOW() - INTERVAL '24 hours'
          AND t.id NOT IN (
            SELECT DISTINCT ON ((FLOOR(EXTRACT(EPOCH FROM recorded_at) / 120))::BIGINT) id
            FROM telemetry
            WHERE recorded_at < NOW() - INTERVAL '12 hours'
              AND recorded_at >= NOW() - INTERVAL '24 hours'
            ORDER BY (FLOOR(EXTRACT(EPOCH FROM recorded_at) / 120))::BIGINT DESC, recorded_at DESC
          )
        """,
        # Entre 24h e 7 dias: mantém 1 por janela de 600s (10 min)
        """
        DELETE FROM telemetry t
        WHERE t.recorded_at < NOW() - INTERVAL '24 hours'
          AND t.recorded_at >= NOW() - INTERVAL '7 days'
          AND t.id NOT IN (
            SELECT DISTINCT ON ((FLOOR(EXTRACT(EPOCH FROM recorded_at) / 600))::BIGINT) id
            FROM telemetry
            WHERE recorded_at < NOW() - INTERVAL '24 hours'
              AND recorded_at >= NOW() - INTERVAL '7 days'
            ORDER BY (FLOOR(EXTRACT(EPOCH FROM recorded_at) / 600))::BIGINT DESC, recorded_at DESC
          )
        """,
        # Acima de 30 dias: mantém 1 por janela de 3600s (1 hora)
        """
        DELETE FROM telemetry t
        WHERE t.recorded_at < NOW() - INTERVAL '30 days'
          AND t.id NOT IN (
            SELECT DISTINCT ON ((FLOOR(EXTRACT(EPOCH FROM recorded_at) / 3600))::BIGINT) id
            FROM telemetry
            WHERE recorded_at < NOW() - INTERVAL '30 days'
            ORDER BY (FLOOR(EXTRACT(EPOCH FROM recorded_at) / 3600))::BIGINT DESC, recorded_at DESC
          )
        """,
    ]

    deleted_total = 0
    with get_conn() as conn:
        with conn.cursor() as cur:
            for sql in queries:
                cur.execute(sql)
                deleted_total += cur.rowcount
        conn.commit()

    return {"ok": True, "deleted": deleted_total}