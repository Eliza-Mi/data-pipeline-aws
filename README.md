# 🔄 Data Pipeline AWS — ETL com S3 + Glue + Redshift

Pipeline ETL batch completo usando AWS Glue (PySpark), S3 e Redshift.  
Extrai dados de fontes diversas, aplica transformações de qualidade e negócio, e carrega no data warehouse.

## Arquitetura

```
Fonte (API/CSV/DB)
      │
      ▼
  S3 Raw (Parquet, particionado por data)
      │
      ▼
  AWS Glue (PySpark)
  ├── Limpeza de dados
  ├── Transformações de negócio
  └── Validação de qualidade
      │
      ▼
  S3 Processed (Parquet/Snappy, particionado por ano/mês)
      │
      ▼
  Amazon Redshift (Data Warehouse)
      │
      ▼
  Amazon QuickSight / BI Tools
```

## Estrutura do Repositório

```
data-pipeline-aws/
├── glue_jobs/
│   ├── extract_raw.py          # Job 1: extrai dados e grava no S3 Raw
│   ├── transform_load.py       # Job 2: transforma e carrega no Redshift
│   └── utils/
│       ├── transformations.py  # Funções PySpark reutilizáveis
│       └── data_quality.py     # Verificações de qualidade
├── sql/
│   └── create_tables.sql       # DDL Redshift + Views analíticas
├── infra/
│   └── cloudformation.yaml     # IaC: S3, IAM, Glue Jobs
├── tests/
│   └── test_transform.py       # Testes unitários (pytest + PySpark local)
├── Makefile                    # Atalhos: test, lint, deploy, upload
├── requirements.txt
└── README.md
```

## Pré-requisitos

- Python 3.10+
- AWS CLI configurado (`aws configure`)
- Conta AWS com permissões para: S3, Glue, Redshift, IAM, CloudFormation

## Início Rápido

### 1. Clone e instale dependências

```bash
git clone https://github.com/seu-usuario/data-pipeline-aws.git
cd data-pipeline-aws
pip install -r requirements.txt
```

### 2. Rode os testes localmente (sem precisar de AWS)

```bash
make test
```

### 3. Deploy da infraestrutura

```bash
make deploy-infra \
  ENV=dev \
  PROJECT=meu-pipeline \
  REDSHIFT_ENDPOINT=cluster.xxxx.us-east-1.redshift.amazonaws.com:5439/dev
```

### 4. Faça upload dos scripts para o S3

```bash
make upload-scripts ENV=dev PROJECT=meu-pipeline
```

### 5. Execute o pipeline

```bash
# Extração
aws glue start-job-run --job-name meu-pipeline-dev-extract-raw

# Transformação (data específica)
make run-transform ENV=dev PROJECT=meu-pipeline DATE=2024-03-15
```

## Parâmetros dos Glue Jobs

| Parâmetro | Job | Descrição |
|---|---|---|
| `--SOURCE_PATH` | extract | Caminho S3 da fonte |
| `--RAW_PATH` | ambos | Caminho S3 da camada raw |
| `--PROCESSED_PATH` | transform | Caminho S3 da camada processed |
| `--REDSHIFT_TABLE` | transform | `schema.tabela` no Redshift |
| `--PROCESS_DATE` | transform | Data a processar `YYYY-MM-DD` |

## Qualidade de Dados

O job de transformação executa validações antes de carregar no Redshift:

- ✅ Sem `order_id` nulos
- ✅ Sem valores negativos em `amount`
- ✅ Status dentro dos valores válidos (`PENDING`, `COMPLETED`, `CANCELLED`, `REFUNDED`)

Se qualquer verificação falhar, o job é abortado com erro e nenhum dado é carregado.

## Desenvolvimento Local

```bash
# Rodar testes com cobertura
make test

# Verificar estilo de código
make lint

# Formatar código
make format
```

## Contribuindo

1. Crie uma branch: `git checkout -b feat/minha-feature`
2. Faça suas alterações e adicione testes
3. `make test && make lint`
4. Abra um Pull Request

## Licença

MIT
