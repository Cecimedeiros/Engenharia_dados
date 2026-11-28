import os
import shutil
import socket
import subprocess
import tempfile
import time
from datetime import datetime, timezone

import psycopg2
import requests
from psycopg2 import sql
from pymongo import MongoClient
from pymongo.server_api import ServerApi
from src import config


class Extract:
    # Localidades consultadas: um município-polo por mesorregião de Pernambuco (IBGE).
    #
    # A Open-Meteo responde por ponto (latitude/longitude), não por área, então a
    # previsão do município-polo representa a região inteira. Cada localidade tem:
    # * mesorregiao -> divisão oficial do IBGE;
    # * regiao      -> região usada no resolve-app (filtro do produto).
    #
    # Um ponto por região do RESOLVE-APP, para o cruzamento com as denúncias:
    # * Fernando de Noronha: arquipélago a ~350 km da costa, com clima próprio
    #   (mesorregião Metropolitana do Recife, no IBGE). No app corresponde a 'Outra'.
    #
    # Esse dicionário também alimenta a tabela dim_city no Neon.
    CIDADES: dict[str, dict] = {
        "recife": {
            "nome": "Recife", "uf": "PE",
            "mesorregiao": "Metropolitana do Recife", "regiao": "RMR",
            "latitude": -8.0492, "longitude": -34.9231,
        },
        "vitoria_de_santo_antao": {
            "nome": "Vitória de Santo Antão", "uf": "PE",
            "mesorregiao": "Mata Pernambucana", "regiao": "Zona da Mata",
            "latitude": -8.1181, "longitude": -35.2914,
        },
        "caruaru": {
            "nome": "Caruaru", "uf": "PE",
            "mesorregiao": "Agreste Pernambucano", "regiao": "Agreste",
            "latitude": -8.2760, "longitude": -35.9819,
        },
        "serra_talhada": {
            "nome": "Serra Talhada", "uf": "PE",
            "mesorregiao": "Sertão Pernambucano", "regiao": "Sertão",
            "latitude": -7.9858, "longitude": -38.2958,
        },
        "fernando_de_noronha": {
            "nome": "Fernando de Noronha", "uf": "PE",
            "mesorregiao": "Metropolitana do Recife", "regiao": "Outra",
            "latitude": -3.8547, "longitude": -32.4247,
        },
    }

    BASE_URL: str = "https://api.open-meteo.com/v1/forecast"

    # Variáveis pedidas à API, por tipo de previsão.
    VARIAVEIS: dict[str, list[str]] = {
        "daily": [
            "temperature_2m_max",
            "temperature_2m_min",
            "uv_index_max",
            "precipitation_sum",
            "rain_sum",
            "precipitation_probability_max",
            "wind_speed_10m_max",
            "wind_gusts_10m_max",
        ],
        "hourly": [
            "temperature_2m",
            "precipitation_probability",
            "precipitation",
            "wind_speed_10m",
            "wind_gusts_10m",
        ],
    }

    PAST_DAYS: int = 7
    FORECAST_DAYS: int = 7

    def __init__(self):
        """Inicializa o extrator. A conexão com o Mongo só é aberta se for usada."""
        self._client: MongoClient | None = None

    @property
    def client(self) -> MongoClient:
        """Cliente do Mongo, criado na primeira vez em que é usado."""
        if self._client is None:
            self._client = MongoClient(config.MONGODB_URI, server_api=ServerApi("1"))
        return self._client

    def close(self) -> None:
        """Fecha a conexão com o Mongo, se estiver aberta."""
        if self._client is not None:
            self._client.close()
            self._client = None

    def __enter__(self):
        """Permite usar o extrator com 'with'."""
        return self

    def __exit__(self, *exc):
        """Fecha a conexão ao sair do bloco 'with'."""
        self.close()

    def extract_forecast(self, cidade: str, tipo: str) -> dict:
        """Busca a previsão (diária ou horária) de uma cidade na API Open-Meteo.

        Parameters
        ----------
        cidade : str
            Chave da cidade em Extract.CIDADES (ex: 'recife').
        tipo : str
            'daily' ou 'hourly'.

        Returns
        -------
        dict
            Resposta JSON bruta da API, acrescida de 'cidade' e 'data_extracao' (UTC).
        """
        cidade_limpa = cidade.lower().strip()
        if cidade_limpa not in self.CIDADES:
            opcoes = ", ".join(self.CIDADES.keys())
            raise ValueError(f"Cidade '{cidade}' inválida. Escolha uma das opções: {opcoes}")
        if tipo not in self.VARIAVEIS:
            raise ValueError(f"Tipo '{tipo}' inválido. Use 'daily' ou 'hourly'.")

        info = self.CIDADES[cidade_limpa]
        params = {
            "latitude": info["latitude"],
            "longitude": info["longitude"],
            tipo: self.VARIAVEIS[tipo],
            "timezone": "America/Sao_Paulo",
            "past_days": self.PAST_DAYS,
            "forecast_days": self.FORECAST_DAYS,
        }

        response = requests.get(self.BASE_URL, params=params, timeout=10)
        response.raise_for_status()

        print(f"Dados '{tipo}' de {cidade_limpa} extraídos com sucesso! ✅")
        print("--------------------------")

        dados = response.json()
        dados["cidade"] = cidade_limpa
        dados["data_extracao"] = datetime.now(timezone.utc)
        return dados

    def extract_daily_forecast(self, cidade: str) -> dict:
        """Previsão diária (temperatura, UV, chuva e vento)."""
        return self.extract_forecast(cidade, "daily")

    def extract_hourly_forecast(self, cidade: str) -> dict:
        """Previsão horária (temperatura, chuva e vento)."""
        return self.extract_forecast(cidade, "hourly")

    def get_from_mongo(self, db_name: str, collection: str, cidade: str) -> dict:
        """Recupera a carga mais recente de uma cidade no MongoDB Atlas.

        Parameters
        ----------
        db_name : str
            Nome do banco de dados no Mongo.
        collection : str
            Nome da coleção (ex: 'WEATHER_DAILY').
        cidade : str
            Cidade cuja carga mais recente será buscada (ex: 'recife').

        Returns
        -------
        dict
            Dicionário com os dados brutos, sem a chave interna '_id'.
        """
        coll = self.client[db_name][collection]

        # Carga mais recente da cidade, pela data de extração
        data = coll.find_one(
            {"cidade": cidade.lower().strip()},
            sort=[("data_extracao", -1)],
        )

        if not data:
            raise ValueError(f"Nenhum dado de '{cidade}' na coleção {collection}")

        data.pop("_id", None)
        return data


class ExtractDenuncias:
    """Denúncias abertas e em andamento por região, lidas do banco do RESOLVE-APP.

    O banco só é alcançável pelo túnel do Cloudflare Access: abre um `cloudflared
    access tcp` numa porta local, conecta em modo somente leitura, faz UMA consulta
    agregada (só contagens, nenhum dado pessoal) e fecha o túnel.
    """

    # região no app -> região da dim_city.
    # 'OUTRA' corresponde a Fernando de Noronha na dim_city.
    REGIOES: dict[str, str] = {
        "REGIAO_METROPOLITANA_DO_RECIFE": "RMR",
        "ZONA_DA_MATA": "Zona da Mata",
        "AGRESTE": "Agreste",
        "SERTAO": "Sertão",
        "OUTRA": "Outra",
    }
    
    STATUS: dict[str, str | None] = {"ABERTA": "abertas", "EM_ANALISE": "em_andamento", "RESOLVIDA": None}

    @staticmethod
    def _cloudflared() -> str:
        """Caminho do executável do cloudflared (PATH ou instalação padrão do Windows)."""
        caminho = shutil.which("cloudflared") or r"C:\Program Files (x86)\cloudflared\cloudflared.exe"
        if not os.path.exists(caminho):
            raise RuntimeError("cloudflared não instalado (Windows: winget install --id Cloudflare.cloudflared)")
        return caminho

    @staticmethod
    def _porta_livre() -> int:
        """Pede ao sistema uma porta local livre para o túnel."""
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    def _abrir_tunel(self, porta: int) -> subprocess.Popen:
        """Abre o túnel do Cloudflare Access na porta local e espera ela responder."""
        processo = subprocess.Popen(
            [
                self._cloudflared(), "access", "tcp",
                "--hostname", config.RESOLVE_DB_HOST.strip(),
                "--url", f"127.0.0.1:{porta}",
                "--service-token-id", config.RESOLVE_CF_CLIENT_ID.strip(),
                "--service-token-secret", config.RESOLVE_CF_CLIENT_SECRET.strip(),
            ],
            stdout=subprocess.DEVNULL,
            stderr=self._log,
        )
        # espera a porta local abrir (até 30 s)
        for _ in range(60):
            if processo.poll() is not None:
                raise RuntimeError("o cloudflared fechou ao abrir o túnel (confira o hostname)")
            try:
                with socket.create_connection(("127.0.0.1", porta), timeout=1):
                    return processo
            except OSError:
                time.sleep(0.5)
        processo.kill()
        raise RuntimeError("o túnel do Cloudflare não abriu a porta local em 30 s")

    def _consultar(self, porta: int) -> list[tuple]:
        """Conecta pelo túnel em modo somente leitura e conta as denúncias por região e status."""
        try:
            conexao = psycopg2.connect(
                host="127.0.0.1", port=porta, dbname=config.RESOLVE_DB_NAME,
                user=config.RESOLVE_DB_USER.strip(), password=config.RESOLVE_DB_PASSWORD.strip(),
                sslmode="prefer", connect_timeout=30,
            )
        except psycopg2.OperationalError as erro:
            texto = str(erro)
            if "password authentication failed" in texto:
                raise RuntimeError("usuário ou senha do Postgres errados") from None
            raise RuntimeError(
                "não conectou pelo túnel: confira o Client ID/Secret do Cloudflare e o hostname"
            ) from None
        conexao.set_session(readonly=True)
        try:
            with conexao.cursor() as cursor:
                cursor.execute(
                    sql.SQL("SELECT regiao::text, status::text, COUNT(*) FROM {} GROUP BY 1, 2").format(
                        sql.Identifier(config.RESOLVE_DB_SCHEMA, "denuncias")
                    )
                )
                return cursor.fetchall()
        except psycopg2.errors.InsufficientPrivilege:
            raise RuntimeError(
                f"sem permissão de leitura em {config.RESOLVE_DB_SCHEMA}.denuncias (pedir o grant)"
            ) from None
        finally:
            conexao.close()

    def _diagnostico(self) -> str:
        """Lê o log do cloudflared e diz qual camada recusou, sem repetir nenhum valor do log."""
        self._log.seek(0)
        log = self._log.read().decode("utf-8", "replace").lower()
        if any(p in log for p in ("403", "forbidden", "unauthorized", "401")):
            return "o Cloudflare recusou o service token (Client ID/Secret errado ou expirado)"
        if any(p in log for p in ("no such host", "not found", "404", "530", "1033")):
            return "o Cloudflare não achou esse hostname (confira RESOLVE_DB_HOST)"
        if "failed to connect to origin" in log or "connection refused" in log:
            return "o Cloudflare aceitou o token, mas o túnel do servidor não alcançou o Postgres"
        return "o túnel abriu, mas a conexão caiu antes do Postgres responder"

    def extract(self) -> list[dict]:
        """Abre o túnel, consulta, fecha o túnel e devolve abertas e em andamento por região."""
        porta = self._porta_livre()
        self._log = tempfile.TemporaryFile()
        tunel = self._abrir_tunel(porta)
        try:
            try:
                contagens = self._consultar(porta)
            except RuntimeError as erro:
                if str(erro).startswith("não conectou pelo túnel"):
                    time.sleep(1)  # dá tempo de o cloudflared registrar o motivo
                    raise RuntimeError(f"não conectou pelo túnel: {self._diagnostico()}") from None
                raise
        finally:
            tunel.terminate()
            try:
                tunel.wait(timeout=10)
            except subprocess.TimeoutExpired:
                tunel.kill()
            self._log.close()

        # região sem denúncias entra com zero
        agora = datetime.now(timezone.utc).replace(tzinfo=None)
        resumo = {
            r: {"regiao": nome, "abertas": 0, "em_andamento": 0, "data_extracao": agora}
            for r, nome in self.REGIOES.items()
        }
        for regiao, status, n in contagens:
            if regiao not in self.REGIOES or status not in self.STATUS:
                raise ValueError(f"valor não mapeado no RESOLVE-APP: regiao={regiao}, status={status}")
            if self.STATUS[status]:
                resumo[regiao][self.STATUS[status]] += n
        return list(resumo.values())
