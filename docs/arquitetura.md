# Arquitetura

```mermaid
flowchart LR
    ONS["Dados abertos do ONS<br/>(Parquet no S3 público)"] -->|fontes.baixar| RAW["Volume raw<br/>/Volumes/.../raw"]
    RAW -->|bronze.ler_arquivos<br/>padroniza tipos por arquivo| B[("bronze_*<br/>Delta")]
    B -->|silver.limpar_*| S[("silver_*<br/>Delta")]
    S -->|qualidade.validar_silver| Q{"checagens<br/>críticas OK?"}
    Q -- não --> X["pipeline para<br/>(gold não é gerada)"]
    Q -- sim --> G[("gold_*<br/>Delta + descrições")]
    G --> D["Painel AI/BI<br/>(dashboards/*.lvdash.json)"]
    G --> A["Genie: perguntas em português<br/>(docs/genie_instrucoes.md)"]
```

## Fontes (ONS)

| Fonte | Conjunto do ONS | Granularidade | Arquivos |
|---|---|---|---|
| `balanco_subsistema` | Balanço de energia nos subsistemas | horária, por subsistema + SIN | 1 por ano |
| `geracao_usina` | Geração por usina em base horária | horária, por usina | 1 por ano até 2021, 1 por mês desde 2022 |
| `carga_diaria` | Carga de energia diária | diária, por subsistema | 1 por ano |

## Camadas

**Bronze**: os dados como chegaram, com duas correções mínimas para poder unir arquivos:
- colunas de medição (`val_*`) viram `double` em todos os arquivos;
- cada linha guarda o arquivo de origem (`_arquivo_origem`) e a hora da ingestão (`_ingerido_em`).

**Silver**: uma linha por chave, nomes em português claro, tipos certos:
- espaços removidos dos códigos (`"N  "` vira `"N"`), `"-"` e texto vazio viram nulo;
- `din_instante` vira `instante` em `TIMESTAMP_NTZ` (hora de Brasília, sem fuso);
- tipo de usina vira `fonte` (`hidraulica`, `termica`, `eolica`, `solar`, `nuclear`);
- medição ausente continua **nula** (não vira zero, para não subestimar a geração);
- deduplicação pela chave natural.

**Qualidade** (entre silver e gold): tabela não vazia, chave única, sem nulos nas colunas-chave,
valores dentro do domínio esperado (subsistemas e fontes) e percentual máximo de medições nulas
(este último só gera aviso). Uma falha crítica interrompe o pipeline.

**Gold**: tabelas prontas para análise, com descrição gravada na própria tabela:

| Tabela | Pergunta que responde |
|---|---|
| `gold_geracao_mensal_fonte` | Quanto cada fonte gerou por mês em cada subsistema, e qual a participação? |
| `gold_matriz_mensal_subsistema` | Como está a matriz elétrica de cada subsistema e do país, mês a mês? Quanto é renovável? |
| `gold_pico_carga_diario` | Qual foi o pico de consumo de cada dia, e a que horas? |
| `gold_top_usinas_mensal` | Quais usinas mais geraram em cada mês? |

## Decisões e problemas reais dos dados

- **Schema muda entre arquivos.** Em `GERACAO_USINA-2`, `val_geracao` é texto
  (`"0E-8"`, `"166.13500000"`) de jan a abr/2026 e número a partir de mai/2026. Ler a pasta de
  uma vez quebra. Solução: ler arquivo por arquivo, converter `val_*` para double e unir por nome.
- **Timestamps em nanossegundos.** O Spark não lê `TIMESTAMP(NANOS)` do Parquet. Com
  `spark.sql.legacy.parquet.nanosAsLong` ele lê como inteiro, e a silver converte com aritmética
  pura para `TIMESTAMP_NTZ`. Assim a hora do pico não depende do fuso da sessão (bug real que um
  teste agora cobre).
- **No Databricks serverless essa config é bloqueada**, mas o runtime lê `TIMESTAMP(NANOS)`
  nativamente como `TIMESTAMP`. A silver trata os dois casos pelo epoch (`unix_micros`), sem
  depender de fuso; o pico de 10/11/2026 no Sudeste sai às 19h nos dois ambientes.
- **Dois leitores, um resultado.** No Databricks, leitura nativa do Spark. No Windows sem
  `winutils.exe` (binário do Hadoop sem fonte oficial), leitura com pyarrow. Os dois entregam o
  mesmo schema para a silver, e `bronze.ler_arquivos` cai no pyarrow sozinho se o Spark falhar.
- **Intercâmbio negativo é válido**: indica que o subsistema está importando energia.
- **"Usina individual"**: as modalidades "Conjunto de Usinas" e "Pequenas Usinas (MMGD)" agregam
  várias plantas e ficam fora do ranking de usinas, mas entram nos totais por fonte.
