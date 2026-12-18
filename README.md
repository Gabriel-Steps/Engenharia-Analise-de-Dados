# Pipeline ETL de Dados COMEX

Pipeline de Engenharia de Dados desenvolvido com **Python, Apache Airflow, Docker e PostgreSQL**, simulando o processamento automatizado de arquivos de vendas de uma operação de comércio exterior.

O projeto tem como objetivo automatizar a ingestão, validação, transformação e persistência de dados recebidos por meio de arquivos CSV, garantindo maior consistência e confiabilidade das informações armazenadas.

## Objetivo

Simular um cenário empresarial no qual um funcionário disponibiliza novos arquivos CSV em uma pasta compartilhada. A partir disso, um pipeline automatizado identifica os arquivos e executa as etapas necessárias para preparar os dados e armazená-los no banco de dados.

## Tecnologias utilizadas

- **Python:** desenvolvimento das etapas de processamento.
- **Pandas:** leitura, manipulação, limpeza e validação dos dados.
- **Apache Airflow:** orquestração e monitoramento do pipeline.
- **Docker:** containerização e gerenciamento do ambiente.
- **PostgreSQL:** armazenamento dos dados estruturados.
- **Psycopg 3:** comunicação entre Python e PostgreSQL.
- **Parquet:** armazenamento intermediário dos DataFrames processados.

## Arquitetura do pipeline

O processamento é organizado em tarefas independentes, coordenadas pelo Apache Airflow.

```text
        Arquivo CSV
             |
             v
    Pasta Compartilhada
             |
             v
     Identificação de
       novos arquivos
             |
             v
       Leitura dos CSVs
             |
             v
       Limpeza dos dados
             |
             v
    Consulta ao PostgreSQL
             |
             v
    Comparação e filtragem
             |
       +-----+-----+
       |           |
       v           v
   Dados       Quarentena
   válidos     de registros
       |         inválidos
       v
   Persistência
   no PostgreSQL
```

## Etapas do processamento

### 1. Identificação dos arquivos

O pipeline verifica a pasta compartilhada em busca de arquivos CSV disponibilizados para processamento.

### 2. Extração dos dados

Os arquivos identificados são carregados utilizando Pandas e convertidos em DataFrames para processamento.

### 3. Limpeza e padronização

São realizadas operações para melhorar a consistência dos dados, incluindo:

- Padronização de informações textuais.
- Tratamento de valores nulos e vazios.
- Conversão de tipos de dados.
- Preparação dos registros para validação.

### 4. Consulta à base de dados

O pipeline consulta os registros existentes no PostgreSQL para permitir a comparação entre os dados recebidos e aqueles já armazenados.

### 5. Validação e filtragem

Os registros são avaliados conforme regras de qualidade de dados, considerando:

- Identificadores duplicados (`sale_id`).
- Registros com informações obrigatórias ausentes.
- Quantidades inválidas.
- Status não permitidos.
- Registros com versões anteriores, considerando o campo `updated_at`.

Registros inválidos ou inconsistentes são separados para quarentena, enquanto os registros válidos seguem para a próxima etapa.

### 6. Persistência dos dados

Os DataFrames processados são armazenados em arquivos Parquet intermediários.

Os registros válidos são preparados para inserção no PostgreSQL utilizando Psycopg 3.

## Estrutura dos dados

A tabela principal utilizada no projeto é `sales`, com informações relacionadas às operações comerciais.

| Campo | Descrição |
|---|---|
| `sale_id` | Identificador da venda |
| `process_number` | Número do processo COMEX |
| `sale_date` | Data da venda |
| `origin_country` | País de origem |
| `destination_country` | País de destino |
| `customer` | Cliente |
| `product_category` | Categoria do produto |
| `quantity` | Quantidade comercializada |
| `unit_value_usd` | Valor unitário em dólares |
| `freight_usd` | Valor do frete em dólares |
| `status` | Situação da venda |
| `updated_at` | Data da última atualização |

## Organização dos dados

O projeto trabalha com diferentes conjuntos de dados durante o processamento:

- **Dados de entrada:** arquivos CSV disponibilizados na pasta compartilhada.
- **Dados intermediários:** arquivos Parquet utilizados entre as tarefas do Airflow.
- **Dados válidos:** registros aprovados pelas regras de validação.
- **Quarentena:** registros que precisam de análise ou correção.

## Execução do projeto

O ambiente utiliza Docker para executar os serviços necessários.

Com o Docker Compose configurado, os containers podem ser iniciados com:

```bash
docker compose up -d
```

Após a inicialização, o pipeline pode ser acompanhado pela interface web do Apache Airflow.

> A configuração das conexões, variáveis de ambiente e volumes deve estar definida no ambiente Docker do projeto.

## Aprendizados e objetivos técnicos

Este projeto busca desenvolver conhecimentos práticos em Engenharia de Dados, especialmente:

- Construção e orquestração de pipelines ETL.
- Desenvolvimento de DAGs no Apache Airflow.
- Integração entre Python e PostgreSQL.
- Manipulação de dados com Pandas.
- Persistência intermediária com Parquet.
- Containerização com Docker.
- Validação e tratamento de qualidade de dados.
- Organização de tarefas e dependências em pipelines.
- Tratamento de duplicidades e atualizações de registros.