# energia-lakehouse

Pipeline lakehouse em **Spark + Delta Lake** sobre os **dados abertos do setor elétrico brasileiro**
(ONS, Operador Nacional do Sistema Elétrico), com camadas bronze, silver e gold, checagens de
qualidade e testes. Executa no **Databricks** (serverless) e em Spark local, com resultados idênticos.

> **English summary.** A medallion lakehouse (bronze/silver/gold) on Brazil's open power-grid data
> from ONS, built with PySpark and Delta Lake on Databricks Free Edition. It ingests ~5.7M hourly
> plant-level generation records for 2026 alone, handles real-world schema drift between monthly files,
> enforces data-quality gates before publishing gold tables, and is covered by unit tests that run
> locally on Spark. The gold layer feeds a version-controlled AI/BI dashboard and a Genie space
> that answers questions about the grid in Portuguese.

![Matriz elétrica do SIN, mês a mês](docs/img/matriz_sin.png)

## Principais resultados

Com os dados de 2025 e 2026 (até nov/2026):

- **87%** da energia gerada no Sistema Interligado Nacional em nov/2026 veio de fontes renováveis.
- No **Nordeste**, a eólica respondeu por **53%** da geração em nov/2026, e a solar por 23%.
- A participação da **hidráulica** no país variou entre 48% e 70% ao longo de 2025 e 2026,
  acompanhando o período seco e o chuvoso.
- Em 10/11/2026, o pico de carga do Sudeste/Centro-Oeste foi de **51.937 MW, às 19h**
  (validado contra o arquivo bruto do ONS, nos dois ambientes).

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
src/energia_lakehouse/   código do pipeline (compartilhado entre Databricks e execução local)
  fontes.py              catálogo dos arquivos do ONS e download
  bronze.py              leitura e padronização entre arquivos
  silver.py              limpeza e padronização
  qualidade.py           checagens de qualidade
  gold.py                tabelas de análise
  pipeline.py            montagem das camadas
  local.py               sessão Spark local
notebooks/               notebooks do Databricks (01_bronze, 02_silver, 03_gold)
dashboards/              painel AI/BI versionado (.lvdash.json)
scripts/                 download dos dados, execução local, gráfico e painel
tests/                   testes com pytest + Spark local
```

## Execução

### Databricks

O repositório é usado como Git folder. Os notebooks rodam em sequência e são parametrizados por
widgets (`catalogo`, `schema`, `anos`, `baixar`):

| Notebook | Saída |
|---|---|
| `notebooks/01_bronze` | schema `workspace.energia`, volume `raw`, download do ONS e tabelas `bronze_*` |
| `notebooks/02_silver` | tabelas `silver_*`, publicadas só se as checagens de qualidade passarem |
| `notebooks/03_gold` | tabelas `gold_*`, com descrição em cada tabela |

Em ambientes sem acesso à internet, os arquivos podem ser carregados no volume `raw` com
`scripts/baixar_dados.py` e o notebook executado com `baixar = nao`. Para execução recorrente, os três
notebooks podem ser encadeados num Job.

O painel é importado a partir de `dashboards/matriz_eletrica.lvdash.json`, e o Genie Space usa as
quatro tabelas `gold_*` com as instruções de `docs/genie_instrucoes.md`.

### Local

Requisitos: Python 3.10 a 3.13 e Java 17 ou superior.

```bash
uv venv --python 3.12
uv pip install pyspark pyarrow "pandas<3" matplotlib pytest
python scripts/baixar_dados.py     # download dos arquivos do ONS
python scripts/rodar_local.py      # bronze, silver, qualidade e gold
python scripts/grafico_matriz.py   # gráfico da matriz elétrica
python -m pytest
```

No Windows, a leitura e a gravação de arquivos locais usam pyarrow, já que o Spark depende do
`winutils.exe` do Hadoop, que não tem distribuição oficial. As transformações continuam em Spark.

## Testes

15 testes com dados pequenos e "sujos", que reproduzem os problemas reais do ONS: códigos com
espaço, `"-"` no lugar de nulo, números gravados como texto, timestamps em nanossegundos e fuso
horário da sessão diferente.

## Fonte dos dados

[Portal de dados abertos do ONS](https://dados.ons.org.br/). Antes de redistribuir os dados, confira
a licença indicada em cada conjunto no portal.

## Roadmap

- Carga incremental (só os arquivos novos) e histórico desde 2000.
- Job agendado para atualizar as tabelas e o painel toda semana.
- Avaliação automática do Genie com um conjunto maior de perguntas e respostas conferidas.
