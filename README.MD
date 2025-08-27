# ETL NYC 311 Service Requests

## Resumo

Pipeline ETL em **PySpark** processando dados NYC 311. Suporta **dummy dataset** para demonstração e **dataset real** via Kaggle.

## Tecnologias

* Python 3.11
* PySpark 4.0
* Kaggle API (`kagglehub`)
* Parquet, Logging

## Estrutura do Projeto

src/
data/
  ├─ dummy\_311.csv
  └─ raw/311/ (dataset real, não subir)
logs/
notebooks/
requirements.txt
README.md
.gitignore

## Como rodar

1️⃣ Clonar:
git clone <URL>
cd 1\_pyspark\_311

2️⃣ Criar e ativar virtualenv:
python -m venv .venv
..venv\Scripts\Activate.ps1  # Windows
pip install --upgrade pip
pip install -r requirements.txt

3️⃣ Rodar dummy dataset:
set USE\_DUMMY=1
python src/etl\_311.py

4️⃣ Rodar dataset real:
python src/download\_data.py
python src/etl\_311.py

## Resultados

* Parquets: data/bronze/311, data/silver/311, data/gold/311
* Logs: logs/etl\_311.log

## Observações

* Dummy dataset (dummy\_311.csv) é usado apenas para demonstração.
* Dataset real é baixado via download\_data.py e processado pelo ETL.
* Diretórios data/raw, logs, e parquet não devem ser versionados no Git (inclusos no .gitignore).
* USE\_DUMMY=1 ativa o dummy dataset; por padrão o ETL processa o dataset real.
