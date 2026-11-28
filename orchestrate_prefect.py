import logging
import sys

from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE
from prefect.schedules import RRule

from src.extract import Extract, ExtractDenuncias
from src.load import Loading
from src.transform import Transform

CIDADES = Extract.CIDADES
DB_MONGO = "OPEN_METEO"
COLECOES = {"daily": "WEATHER_DAILY", "hourly": "WEATHER_HOURLY"}
TABELAS_FATO = ["forecast_daily", "forecast_hourly", "urban_risk_daily"]


class _SemResetDeConexao(logging.Filter):
    """No Windows, o asyncio registra como ERROR uma conexão que o outro lado já
    fechou (ConnectionResetError em _call_connection_lost). É ruído do encerramento,
    não falha da pipeline; se tiver outro erro do asyncio continua aparecendo."""

    def filter(self, record: logging.LogRecord) -> bool:
        """Descarta só o registro de ConnectionResetError em _call_connection_lost."""
        erro = record.exc_info[1] if record.exc_info else None
        return not (isinstance(erro, ConnectionResetError) and "_call_connection_lost" in record.getMessage())


logging.getLogger("asyncio").addFilter(_SemResetDeConexao())


# --- EXTRAÇÃO (API -> bronze) ---

@task(retries=3, retry_delay_seconds=10)
def extract(cidade: str, tipo: str) -> dict:
    """Busca na API Open-Meteo a previsão de uma cidade ('daily' ou 'hourly')."""
    logger = get_run_logger()
    logger.info(f"Extraindo previsão '{tipo}' para {cidade}...")
    with Extract() as extractor:
        return extractor.extract_forecast(cidade, tipo)


@task(retries=3, retry_delay_seconds=5, cache_policy=NO_CACHE)
def load_bronze(doc: dict, collection: str) -> None:
    """Grava o JSON bruto no Mongo (bronze), um documento por cidade por dia."""
    logger = get_run_logger()
    with Loading() as loader:
        loader.load_mongo(doc, DB_MONGO, collection)
    logger.info(f"Bruto de {doc['cidade']} gravado em {DB_MONGO}.{collection} (upsert)")


@task(retries=3, retry_delay_seconds=5)
def read_bronze(collection: str) -> list[dict]:
    """Lê do Mongo a carga mais recente de cada cidade."""
    logger = get_run_logger()
    logger.info(f"Lendo a carga mais recente de cada cidade em {DB_MONGO}.{collection}")
    with Extract() as extractor:
        return [extractor.get_from_mongo(DB_MONGO, collection, c) for c in CIDADES]


@task(cache_policy=NO_CACHE)
def extract_denuncias() -> list[dict]:
    """Denúncias abertas e em andamento por região."""
    logger = get_run_logger()
    try:
        registros = ExtractDenuncias().extract()
    except Exception as erro:  # etapa opcional: o clima não pode parar se o banco do app estiver fora do ar
        logger.warning(f"Denúncias do RESOLVE-APP não atualizadas: {erro}")
        return []
    logger.info(f"Denúncias (abertas, em andamento): { {r['regiao']: (r['abertas'], r['em_andamento']) for r in registros} }")
    return registros


# --- TRANSFORMAÇÃO (Spark: bronze -> prata e ouro) ---

@task(cache_policy=NO_CACHE)
def transform(docs_daily: list[dict], docs_hourly: list[dict]) -> dict[str, list[dict]]:
    """Gera no Spark a prata (diária e horária) e a ouro (risco), conferindo bronze x prata."""
    logger = get_run_logger()
    with Transform() as st:
        daily = st.silver(docs_daily, "daily").cache()
        hourly = st.silver(docs_hourly, "hourly")
        gold = st.gold_risk(daily)

        # confere bronze vs. prata, cidade a cidade: nenhuma linha pode se perder
        for tipo, docs, df in (("daily", docs_daily, daily), ("hourly", docs_hourly, hourly)):
            contagem = st.contar_por_cidade(df)
            for doc in docs:
                n_bronze = len(doc[tipo]["time"])
                n_prata = contagem.get(doc["cidade"], 0)
                logger.info(f"{tipo} {doc['cidade']}: bronze={n_bronze} | prata={n_prata}")
                if n_bronze != n_prata:
                    raise ValueError(
                        f"{tipo} {doc['cidade']}: perda de registros ({n_bronze} -> {n_prata})"
                    )

        return {
            "forecast_daily": st.to_records(daily),
            "forecast_hourly": st.to_records(hourly),
            "urban_risk_daily": st.to_records(gold),
        }


# --- CARGA (Neon) ---

@task(retries=3, retry_delay_seconds=10)
def prepare_neon() -> None:
    """Cria as tabelas (se não existirem) e grava a dimensão de cidades."""
    logger = get_run_logger()
    dim = [{"city": c, **info} for c, info in CIDADES.items()]
    with Loading() as loader:
        loader.create_schema()
        loader.upsert_neon(dim, "dim_city")
    logger.info(f"dim_city atualizada com {len(dim)} localidades")


@task(retries=3, retry_delay_seconds=10, cache_policy=NO_CACHE)
def load_neon(registros: list[dict], table_name: str) -> None:
    """Grava os registros numa tabela do Neon por upsert na chave primária."""
    logger = get_run_logger()
    with Loading() as loader:
        n = loader.upsert_neon(registros, table_name)
    logger.info(f"{n} registros gravados (upsert) no Neon (tabela: {table_name})")


# --- FLUXO PRINCIPAL ---

@flow(name="ETL OpenMeteo Weather Prefect", log_prints=True)
def run_etl():
    """Fluxo completo: API -> Mongo -> Spark -> Neon, mais as denúncias do RESOLVE-APP."""
    # 1. API -> bronze (Mongo)
    for tipo, colecao in COLECOES.items():
        for cidade in CIDADES:
            doc = extract(cidade, tipo)
            load_bronze(doc, colecao)

    # 2. bronze -> Spark (prata + ouro)
    tabelas = transform(read_bronze(COLECOES["daily"]), read_bronze(COLECOES["hourly"]))

    # 3. Neon (upsert)
    prepare_neon()
    for nome in TABELAS_FATO:
        load_neon(tabelas[nome], nome)

    # 4. RESOLVE-APP -> Neon (resumo por região, para o cruzamento com o risco)
    denuncias = extract_denuncias()
    if denuncias:
        load_neon(denuncias, "denuncias_regiao")


# --- AGENDAMENTO ---
# Todo domingo às 9h (horário de Brasília), de 29/11 até 12/12/2026.
AGENDA = RRule(
    "DTSTART:20261129T090000\n"
    "RRULE:FREQ=WEEKLY;BYDAY=SU;BYHOUR=9;BYMINUTE=0;UNTIL=20261212T235959",
    timezone="America/Sao_Paulo",
)


if __name__ == "__main__":
    if "--agendar" in sys.argv:
        # Registra o deployment com a agenda e fica escutando: o processo
        # (e o `prefect server start`) precisam continuar abertos.
        run_etl.serve(
            name="etl-semanal-domingo-9h",
            schedules=[AGENDA],
            description="ETL Open-Meteo -> Mongo -> Spark -> Neon, todo domingo às 9h até 12/12.",
        )
    else:
        run_etl()  # execução única, na hora
