# NASA Lakehouse EONET

Projeto final de Engenharia de Dados para ingestão e análise de eventos naturais publicados pela [NASA EONET API v3](https://eonet.gsfc.nasa.gov/docs/v3). A solução organiza dados de incêndios florestais, vulcões, inundações e deslizamentos em arquitetura Medallion no Databricks, com arquivos JSON na Landing, tabelas Delta e processamento distribuído.

## Arquitetura

```mermaid
flowchart LR
  A[NASA EONET API v3] --> B[Extração por categoria e período]
  B --> C[Landing JSON em Volume UC]
  C --> D[Auto Loader]
  D --> E[Bronze Delta: respostas da API]
  E --> F[Silver Delta: eventos normalizados, DQ e MERGE]
  F --> G1[Gold: monitoramento_operacional]
  F --> G2[Gold: concentracao_geografica]
  F --> G3[Gold: planejamento_mensal]
```

**Landing** preserva respostas da API. **Bronze** registra uma linha por resposta/arquivo, com eventos originais e metadados de ingestão. **Silver** explode e normaliza eventos, deduplica por `id_evento` e aplica MERGE Delta. **Gold** reconstrói três tabelas analíticas a partir da Silver.

## Tecnologias

| Tecnologia | Uso |
|---|---|
| NASA EONET API v3 | Catálogo de eventos, categorias, datas, fontes e geometrias |
| Databricks / Apache Spark | Execução dos notebooks e processamento distribuído |
| Unity Catalog Volumes | Landing e armazenamento de schema/checkpoint |
| Auto Loader | Descoberta incremental de arquivos novos na Landing |
| Delta Lake | Persistência Bronze/Silver/Gold, MERGE e histórico de operações |
| Databricks Asset Bundles | Definição e implantação do Job em `databricks.yml` |

## Estrutura do repositório

```text
.
├── README.md
├── databricks.yml
└── notebooks/
    ├── 00_setup_lakehouse.ipynb
    ├── 01_bronze_ingestao_nasa.ipynb
    ├── 02_silver_eventos.ipynb
    └── 03_gold_eventos.ipynb
```

## Ingestão e processamento

O notebook Bronze consulta `/api/v3/events` por categoria e intervalo, grava o JSON original em diretórios particionados por `categoria`, `ano`, `mes` e `intervalo`, e inclui `RUN_ID`. Erros de conexão, HTTP 429 e HTTP 5xx têm tentativas com espera exponencial; quando presente, `Retry-After` é respeitado. Consultas que alcançam o limite de segurança são subdivididas, e a extração falha se não for possível subdividir sem risco de truncamento.

Auto Loader lê JSON multiline, mantém schema e checkpoint próprios e grava tabelas `nasa_eonet.bronze.incendios_florestais_raw`, `nasa_eonet.bronze.vulcoes_raw`, `nasa_eonet.bronze.inundacoes_raw` e `nasa_eonet.bronze.deslizamentos_de_terra_raw`. Os metadados incluem horário, arquivo, categoria, ano e execução.

Silver agrega os eventos em `nasa_eonet.silver.eventos`. `id_evento` é a chave de negócio. Um SHA-256 do JSON do evento identifica mudanças de conteúdo; a ordenação usa horário de observação da ingestão e caminho de origem para selecionar uma versão por ID. O MERGE insere eventos novos e atualiza conteúdo diferente quando a versão observada é posterior. Chaves sem ID interrompem o processamento. Métricas de qualidade são exibidas no notebook; nem todas as violações (por exemplo, título ou data ausente) são atualmente bloqueantes.

Gold contém:

| Tabela | Conteúdo |
|---|---|
| `nasa_eonet.gold.monitoramento_operacional` | Situação, observações, fontes, idade desde observação e faixa de recência por evento |
| `nasa_eonet.gold.concentracao_geografica` | Eventos com geometria Point válida agregados em células aproximadas de 2° |
| `nasa_eonet.gold.planejamento_mensal` | Eventos por ano, mês e categoria com situação, participação e ranking; mês derivado da primeira observação |

Gold usa `CREATE OR REPLACE TABLE AS SELECT` sobre Silver: cada execução reconstrói as agregações e reflete alterações nela. Células geográficas não equivalem a limites administrativos; geometrias que não sejam pontos não entram nessa tabela.

## Estratégia incremental e limites da fonte

A documentação oficial da EONET v3 lista filtros como `category`, `status`, `start`, `end`, `days` e `limit`, mas não documenta filtro por data de modificação do registro. `start`/`end` filtram datas associadas aos eventos e não constituem cursor confiável de alterações. Por isso, esta implementação não afirma buscar exclusivamente registros novos ou alterados.

O Job configura o ano de 2024. Para manter essa semântica e não deixar de fora alterações de eventos antigos, cada execução consulta novamente todos os meses do ano selecionado. Isso não reduz as chamadas à API, mas permite reencontrar versões atuais e comparar seu hash na Silver. Reconsultas podem gerar novas cópias físicas dos mesmos eventos na Landing; o nome de arquivo inclui `RUN_ID`, Auto Loader processa cada arquivo uma vez pelo checkpoint, Bronze mantém as respostas e Silver deduplica e faz MERGE por ID/hash. Uma consulta incremental de janela móvel só deve ser adotada junto com parâmetros temporais apropriados e após aceitar a limitação de alterações em eventos fora da janela.

O horário de sucesso é salvo em `last_successful.json` somente após a extração terminar e cada arquivo anunciado ser localizado na Landing. A falha antes dessa validação mantém o estado anterior. Esse marcador registra a execução, mas não é um cursor de modificação da NASA nem é usado para reduzir o período consultado. Falhas posteriores na ingestão Bronze não revertem a extração já concluída; a reexecução consulta novamente o ano, preservando a possibilidade de reprocessamento. A API não permite comprovar exclusivamente novos ou alterados sem reler o período.

## Orquestração

O `databricks.yml` declara o Job `pipeline_nasa_eonet`, com concorrência máxima de uma execução e nove tasks encadeadas:

| Task | Fase | Dependência |
|---|---|---|
| `bronze_incendios` | Bronze | — |
| `bronze_vulcoes` | Bronze | `bronze_incendios` |
| `bronze_inundacoes` | Bronze | `bronze_vulcoes` |
| `bronze_deslizamentos` | Bronze | `bronze_inundacoes` |
| `silver_incendios` | Silver | `bronze_deslizamentos` |
| `silver_vulcoes` | Silver | `silver_incendios` |
| `silver_inundacoes` | Silver | `silver_vulcoes` |
| `silver_deslizamentos` | Silver | `silver_inundacoes` |
| `gold_eventos` | Gold | `silver_deslizamentos` |

As quatro tasks Bronze apontam ao mesmo notebook com parâmetros de categoria e ano 2024; as quatro Silver também usam parâmetros por categoria/ano. A task Gold executa o notebook de agregações.

## Resultados e evidências de execução

Consulta ao Workspace em 12/12/2026 pelo Databricks CLI v1.28.0, perfil `lakehouse`. Job `pipeline_nasa_eonet`, ID `966341130035474`. A execução concluída mais recente foi o run `915087138818891`, iniciada às 03:31:53 (America/Sao_Paulo), concluída com sucesso em 4 min 21 s. Todas as nove tasks terminaram com `SUCCESS`:

| Task | Resultado | Duração aproximada |
|---|---|---:|
| `bronze_incendios` | SUCCESS | 48 s |
| `bronze_vulcoes` | SUCCESS | 38 s |
| `bronze_inundacoes` | SUCCESS | 25 s |
| `bronze_deslizamentos` | SUCCESS | 20 s |
| `silver_incendios` | SUCCESS | 29 s |
| `silver_vulcoes` | SUCCESS | 25 s |
| `silver_inundacoes` | SUCCESS | 21 s |
| `silver_deslizamentos` | SUCCESS | 19 s |
| `gold_eventos` | SUCCESS | 28 s |

As durações acima incluem o setup reportado por task quando disponível; o Job reportou 261.441 ms no total. Houve uma execução anterior com falha em `bronze_deslizamentos`: a validação tentou ler `nasa_eonet.bronze.deslizamentos_de_terra_raw`, que não existia, e as tasks dependentes foram marcadas `UPSTREAM_FAILED`. A execução bem-sucedida posterior não criou uma tabela Bronze de deslizamentos; essa ausência continua visível no catálogo e deve ser investigada antes de afirmar cobertura dessa categoria.

Contagens consultadas por SELECT no Warehouse do Workspace. Na Bronze, “respostas” são linhas/arquivos JSON; “ocorrências” contam elementos dentro de `events` e podem repetir o mesmo evento entre respostas. Na Silver, os IDs distintos são a contagem de eventos. Na Gold, a granularidade é própria de cada tabela.

| Camada | Tabela | Registros | Validação observada |
|---|---|---:|---|
| Bronze | `incendios_florestais_raw` | 36 respostas; 15.268 ocorrências | Tabela presente |
| Bronze | `vulcoes_raw` | 46 respostas; 164 ocorrências | Tabela presente |
| Bronze | `inundacoes_raw` | 11 respostas; 396 ocorrências | Tabela presente |
| Bronze | `deslizamentos_de_terra_raw` | Não existe no catálogo | Não foi possível contar; conferir execução/arquivos da categoria |
| Silver | `eventos` | 10.131 linhas; 10.131 IDs distintos | 0 IDs inválidos ou duplicados |
| Gold | `monitoramento_operacional` | 10.131 eventos | Igual à contagem da Silver |
| Gold | `concentracao_geografica` | 1.248 células | Soma de eventos por célula: 10.131 |
| Gold | `planejamento_mensal` | 58 combinações mês/categoria | Soma de eventos: 10.131 |

As três tabelas Gold do notebook estão presentes. O catálogo também contém `eventos_por_categoria` e `evolucao_mensal`, que não são criadas pelo notebook Gold atual e não foram incluídas nas contagens acima.

As métricas de qualidade consultadas na Silver foram: 10.131 linhas; 10.131 IDs distintos; IDs nulos/vazios: 0; títulos nulos/vazios: 0; categorias vazias: 0; datas da geometria ausentes quando havia geometria: 0; situação conflitante com data de encerramento: 0.

O histórico Delta consultado mostra Silver versão 8 com `MERGE` de zero linhas de origem, zero inserções e zero atualizações; a versão 7 imediatamente anterior também teve zero linhas. Isso comprova reexecução sem alterações para esses dois passos vazios. As versões 5 e 6 inseriram, respectivamente, 5.615 e 46 linhas. Gold foi reconstruída: `monitoramento_operacional` versão 1 com 10.131 saídas, `concentracao_geografica` versão 2 com 1.248 e `planejamento_mensal` versão 1 com 58. Esses dados comprovam a execução bem-sucedida e passos de MERGE sem alterações, mas não comprovam uma segunda execução integral com o mesmo conjunto não vazio.

**Correspondência do código:** os notebooks Silver e Gold exportados do Workspace correspondem ao texto local no momento da comparação; o notebook Bronze do Workspace difere do local e não contém as correções locais de `Retry-After`/estado de extração. Assim, as contagens e o run acima são evidências reais da versão implantada naquele momento, mas não validam as correções Bronze ainda não implantadas. As nove tasks do Job remoto correspondem às chaves e dependências esperadas; `databricks.yml` local permaneceu idêntico ao original.

## Execução

Pré-requisitos: Workspace Databricks com Unity Catalog, permissões para criar catálogo/schema/volumes/tabelas e executar Jobs, compute com suporte a Auto Loader/Delta, e CLI Databricks compatível com Asset Bundles.

```bash
databricks version
databricks auth profiles
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev pipeline_nasa_eonet
```

Configure a autenticação do CLI conforme o mecanismo aprovado pelo Workspace. O `00_setup_lakehouse.ipynb` cria catálogo, schemas e volumes antes do Job. Valide as permissões e a configuração de compute/cluster no Workspace; elas não estão explicitadas no bundle atual.

## Limitações e evolução

- A API não expõe, na documentação v3 consultada, cursor oficial de alteração. A extração anual completa detecta mudanças ao reler os dados, mas não economiza chamadas.
- A extração histórica anual repete consultas quando executada novamente; a Silver mantém o estado lógico por ID e hash.
- Os registros de qualidade de título, categoria e datas são medidos, mas somente ID inválido bloqueia o MERGE.
- As Gold são reconstruídas integralmente a cada execução, não por atualização incremental física.
- Próximas melhorias justificáveis incluem persistir métricas DQ em tabela de auditoria, estabelecer alertas para violações e validar no Workspace o ciclo completo com duas execuções controladas.
