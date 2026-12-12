# energia-lakehouse

Pipeline lakehouse em **Spark + Delta Lake** sobre os **dados abertos do setor elétrico brasileiro**
(ONS, Operador Nacional do Sistema Elétrico), com camadas bronze, silver e gold, checagens de
qualidade e testes. Roda no **Databricks Free Edition** (serverless) e também no PC, com os mesmos resultados.

> **English summary.** A medallion lakehouse (bronze/silver/gold) on Brazil's open power-grid data
> from ONS, built with PySpark and Delta Lake on Databricks Free Edition. It ingests ~5.7M hourly
> plant-level generation records for 2026 alone, handles real-world schema drift between monthly files,
> enforces data-quality gates before publishing gold tables, and is covered by unit tests that run
> locally on Spark. The gold layer feeds a version-controlled AI/BI dashboard and a Genie space
> that answers questions about the grid in Portuguese.

![Matriz elétrica do SIN, mês a mês](docs/img/matriz_sin.png)

## O que o pipeline responde

Com os dados de 2025 e 2026 (até nov/2026):

- **87%** da energia gerada no Sistema Interligado Nacional em nov/2026 veio de fontes renováveis.
- No **Nordeste**, a eólica respondeu por **53%** da geração em nov/2026, e a solar por 23%.
- A participação da **hidráulica** no país variou entre 48% e 70% ao longo de 2025 e 2026,
  acompanhando o período seco e o chuvoso.
- Em 10/11/2026, o pico de carga do Sudeste/Centro-Oeste foi de **51.937 MW, às 19h**
  (conferido contra o arquivo bruto do ONS, no PC e no Databricks).

## Painel (Databricks AI/BI)

O painel fica versionado no repositório em
[dashboards/matriz_eletrica.lvdash.json](dashboards/matriz_eletrica.lvdash.json), gerado por
`scripts/gerar_painel.py`. As cores seguem uma paleta categórica validada para daltonismo e para
os temas claro e escuro.

![Painel: indicadores e participação por fonte](docs/img/painel_topo.jpg)
![Painel: geração por região, maiores usinas e pico de carga](docs/img/painel_detalhes.jpg)

## Assistente em linguagem natural (Genie)

Um Genie Space sobre as 4 tabelas gold responde perguntas em português e mostra o SQL que usou.
As instruções dadas a ele estão em [docs/genie_instrucoes.md](docs/genie_instrucoes.md)
(o que é o SIN, quais fontes são renováveis, unidades e o cuidado com o mês incompleto).

![Genie respondendo sobre o pico de carga do Sudeste](docs/img/genie_pico.jpg)

Perguntas usadas como teste, conferidas contra as tabelas gold:

| Pergunta | Resposta do Genie | Conferência |
|---|---|---|
| Quanto da energia gerada no Brasil foi renovável em nov/2026, comparado a nov/2025? | 87,28% contra 82,19% | igual à gold |
| Qual foi o maior pico de carga do Sudeste em nov/2026, em que dia e a que horas? | 61.811 MW em 25/11, às 11h | igual à gold |

## Arquitetura

```
ONS (S3 público) → Volume raw → bronze_* → silver_* → [qualidade] → gold_* → painel / assistente
```

Detalhes, diagrama e decisões em [docs/arquitetura.md](docs/arquitetura.md).

| Camada | Tabelas |
|---|---|
| Bronze | `bronze_balanco_subsistema`, `bronze_geracao_usina`, `bronze_carga_diaria` |
| Silver | `silver_balanco_subsistema`, `silver_geracao_usina`, `silver_carga_diaria` |
| Gold | `gold_geracao_mensal_fonte`, `gold_matriz_mensal_subsistema`, `gold_pico_carga_diario`, `gold_top_usinas_mensal` |

### Problemas reais que o pipeline resolve

- **O schema muda entre arquivos do mesmo conjunto**: `val_geracao` é texto de jan a abr/2026 e
  número depois. Cada arquivo é lido sozinho e padronizado antes da união.
- **Timestamps em nanossegundos** que o Spark não lê: lidos como inteiro e convertidos para
  `TIMESTAMP_NTZ` sem depender de fuso horário.
- **Medições ausentes** (cerca de 7% na geração por usina) ficam nulas e são contadas na gold
  (`medicoes_sem_valor`), em vez de virarem zero.
- **Portas de qualidade**: chave única, domínios válidos e nulos nas chaves; uma falha crítica
  impede a gold de ser publicada.

## Estrutura

```
src/energia_lakehouse/   código do pipeline (o mesmo no PC e no Databricks)
  fontes.py              catálogo dos arquivos do ONS e download
  bronze.py              leitura e padronização entre arquivos
  silver.py              limpeza e padronização
  qualidade.py           checagens de qualidade
  gold.py                tabelas de análise
  pipeline.py            montagem das camadas
  local.py               Spark local (PC)
notebooks/               notebooks do Databricks (01_bronze, 02_silver, 03_gold)
dashboards/              painel AI/BI versionado (.lvdash.json)
scripts/                 baixar dados, rodar local, gerar gráfico e painel
tests/                   testes com pytest + Spark local
```

## Rodar no Databricks (Free Edition)

1. Crie uma conta gratuita no [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. Em **Workspace → Create → Git folder**, conecte este repositório.
3. Abra `notebooks/01_bronze` e clique em **Run all**. Ele cria o schema `workspace.energia`,
   o volume `raw`, baixa os arquivos do ONS e grava as tabelas bronze.
   - Se o download falhar (sem acesso à internet), baixe os arquivos no PC com
     `scripts/baixar_dados.py`, envie-os ao volume `raw` (uma pasta por fonte) e rode com o
     parâmetro `baixar = nao`.
4. Rode `notebooks/02_silver` e depois `notebooks/03_gold`.
5. Painel: em **Workspace → Import**, envie `dashboards/matriz_eletrica.lvdash.json`.
6. Genie: em **Genie → New**, escolha as 4 tabelas `gold_*` e cole as instruções de
   `docs/genie_instrucoes.md`.
7. Para agendar, crie um **Job** com os três notebooks em sequência.

## Rodar no PC (Windows, Linux ou macOS)

Requisitos: Python 3.10 a 3.13 e Java 17 ou mais novo.

```powershell
uv venv --python 3.12
uv pip install pyspark pyarrow "pandas<3" matplotlib pytest
.venv\Scripts\python scripts\baixar_dados.py
.venv\Scripts\python scripts\rodar_local.py
.venv\Scripts\python scripts\grafico_matriz.py
.venv\Scripts\python -m pytest
```

Se o Java não estiver instalado, extraia um JDK 17 (por exemplo, o Temurin em formato zip) em
`.tools/jdk-17...`: o projeto encontra sozinho. No Windows, as leituras e gravações locais usam
pyarrow, porque o Spark precisa do `winutils.exe` do Hadoop para mexer em arquivos, e esse
binário não tem distribuição oficial. As transformações continuam em Spark.

## Testes

15 testes com dados pequenos e "sujos", que reproduzem os problemas reais do ONS: códigos com
espaço, `"-"` no lugar de nulo, números gravados como texto, timestamps em nanossegundos e fuso
horário da sessão diferente.

## Fonte dos dados

[Portal de dados abertos do ONS](https://dados.ons.org.br/). Antes de redistribuir os dados, confira
a licença indicada em cada conjunto no portal.

## Próximos passos

- Carga incremental (só os arquivos novos) e histórico desde 2000.
- Job agendado para atualizar as tabelas e o painel toda semana.
- Avaliação automática do Genie com um conjunto maior de perguntas e respostas conferidas.
