# projeto-erp-dti

Giro de estoque e risco de ruptura de uma distribuidora atacadista paraense, com painéis e um assistente de consulta em linguagem natural. Projeto do Desafio de Dados dti Digital × Databricks (CESUPA 2026.2), construído na Databricks Free Edition.

A base é a extração de um ERP Odoo da **Distribuidora Igarapé Ltda.**, uma empresa fictícia com 4 centros de distribuição (Belém, Castanhal, Marabá e Santarém) e dados de 01/01/2023 a 30/09/2026. Os dados são 100% fictícios, mas são tratados como reais: os dados pessoais são mascarados na silver e o acesso é restrito no catálogo (`docs/LGPD.md`). Nenhum dado do ERP entra no Git.

## O que o projeto entrega

| Entrega | Onde está | O que responde |
| --- | --- | --- |
| Pipeline medalhão (bronze → silver → gold) | `pipelines/projeto-erp-dti-medalhao/` | Dados limpos, conferidos e prontos para consumo, reprocessáveis a cada entrega do ERP |
| Painel **Risco de Ruptura** | `dashboards/Risco de Ruptura.lvdash.json` | O que vai faltar, quando, por quê, e quais fornecedores atrasam |
| Painel **Calendário Regional** | `dashboards/Calendário Regional.lvdash.json` | Como Círio, Semana Santa, Natal e eventos locais mexem na venda de cada região |
| Espaço **Genie** | `genie/instrucoes.md` e `genie/exemplos.sql` | Perguntas em português sobre risco, compras, eventos e clientes |
| Previsão de demanda semanal | `notebooks/20_comparar_previsao_demanda` → `gold.previsao_demanda` | Venda prevista por categoria × CD nas próximas 4 semanas |
| Classificador de ruptura | `notebooks/21_classificar_risco_ruptura` → `gold.previsao_risco_ruptura` | Probabilidade de cada produto × CD zerar o estoque em 28 dias |

### Onde abrir no Databricks

- **Painéis:** menu **Dashboards**, depois `Risco de Ruptura`, com as páginas Visão geral, Ranking, Fornecedores e Saúde dos dados, e `Calendário Regional`, com as páginas Pará, Belém, Castanhal, Marabá e Santarém. Para recriar um painel em outro workspace, use **Dashboards → Create → Import dashboard from file** com o `.lvdash.json` da pasta `dashboards/`.
- **Genie:** menu **Genie**, no espaço do projeto. Para recriar: **Genie → New**, selecione as tabelas da gold listadas no início de `genie/instrucoes.md`, cole as instruções, cadastre cada consulta de `genie/exemplos.sql` como consulta de confiança e compartilhe com o grupo `consumidores_projeto_erp_dti`.
- **Tabelas:** menu **Catalog**, catálogo `estoque`, schema `gold`. O dicionário está em `docs/DICIONARIO_GOLD.md`, e cada tabela e coluna também tem comentário no catálogo.

Perguntas que o Genie foi validado a responder, entre outras (a tabela de testes está no fim de `genie/instrucoes.md`):

- Quais produtos estão com risco de ruptura essa semana?
- Qual fornecedor tem mais pedidos de compra em atraso?
- Por que o produto X está classificado como risco alto?
- O que falta para o próximo Círio em Belém?
- Qual região sofreu mais ruptura na Semana Santa?
- Quais clientes foram mais afetados por falta no último mês completo?

## Arquitetura

```text
Volume erp_raw (zips do ERP)  ──┐
Volume referencias (IBGE,      ─┼─>  bronze  ──>  silver  ──>  gold  ──>  painéis, Genie
  feriados e eventos)          ─┘     (bruto)      (limpo,       (consumo)
                                                    mascarado)     │
                                                                   └──>  notebooks 20 e 21 (modelos)
```

| Catálogo | Uso |
| --- | --- |
| `estoque` | Principal. É o que alimenta os painéis e o Genie. |
| `estoque_teste` | Descartável. Recebe uma entrega incremental simulada para provar que a pipeline escala sem mudar código. |

Cada catálogo tem os schemas `bronze`, `silver`, `gold` e `ops`. O `ops` guarda as checagens de qualidade, a quarentena e o salt dos hashes, e só a equipe tem acesso a ele.

A pipeline `projeto-erp-dti-medalhao` é uma Lakeflow Declarative Pipeline com uma única pasta de código, `pipelines/projeto-erp-dti-medalhao/`, e estes parâmetros:

| Parâmetro | Valor |
| --- | --- |
| `projeto_erp.catalogo` | `estoque`. A pipeline `projeto-erp-dti-medalhao-teste` usa a mesma pasta com `estoque_teste`. |
| `projeto_erp.data_referencia` | `auto`: o "hoje" das métricas é a data de corte da entrega mais recente, e não a data do sistema. |
| `projeto_erp.inicio_operacao` | `2022-12-31` |
| `projeto_erp.fuso_padrao` | `America/Belem` |
| `projeto_erp.empresa_id` | `1` |

### Estrutura do repositório

```text
pipelines/projeto-erp-dti-medalhao/
├── transformations/
│   ├── bronze/       leitura das entregas do ERP e das referências (Auto Loader)
│   ├── silver/       limpeza, tipos, fuso por CD, deduplicação, mascaramento
│   ├── qualidade/    checagens entre tabelas (ops.dq_*)
│   └── gold/         dimensões, fatos, fator sazonal, risco, eventos, histórico, saúde dos dados
└── utilities/        regras de cálculo em funções puras, testadas em tests/
notebooks/            recebimento de entregas, referências, testes, backtest e modelos
sql/                  setup, permissões, tags e testes de aceite (90 a 95)
dashboards/           exportação dos 2 painéis
genie/                instruções e consultas de exemplo do espaço Genie
referencias/          IBGE, feriados e eventos regionais (fontes versionadas)
docs/                 contrato de entrega, decisões, qualidade, LGPD e dicionários
tests/                testes unitários (pytest)
```

## Como rodar

### Na primeira vez

1. No SQL Editor, rode `sql/00_setup.sql` para criar o catálogo `estoque`, os schemas, os volumes e o salt. Depois rode `sql/10_permissoes.sql`, para os grants dos grupos `equipe_projeto_erp_dti` e `consumidores_projeto_erp_dti`. Confira se você está no grupo da equipe. Sem isso, os testes falham com `INSUFFICIENT_PERMISSIONS` em tabelas criadas por outra pessoa.
2. Em **Workspace**, crie um Git folder com este repositório.
3. Em **Jobs & Pipelines**, crie a pipeline `projeto-erp-dti-medalhao`. Aponte o código para a pasta `pipelines/projeto-erp-dti-medalhao/` e preencha os parâmetros da tabela acima.
4. `sql/11_tags_gold.sql` aplica as tags de domínio da gold. Rode depois da primeira execução completa da pipeline e dos notebooks 20 e 21.

### Ordem de execução

| Passo | O quê | Observação |
| --- | --- | --- |
| 1 | `notebooks/05_baixar_municipios_ibge` | Copia a lista de municípios versionada em `referencias/ibge/` para o volume. Uma vez por catálogo. |
| 2 | `notebooks/06_publicar_calendario` | Publica feriados e eventos no volume. Uma vez por catálogo, e de novo sempre que um JSON do calendário mudar. Sem isso, a bronze falha. |
| 3 | `notebooks/00_receber_entrega` | Copie os zips para `/Volumes/estoque/bronze/erp_raw/recebidos/<data_corte>/` e rode com `data_corte` e `tipo`. Ver `docs/CONTRATO_ENTREGA.md`. |
| 4 | Pipeline `projeto-erp-dti-medalhao` | Botão **Run pipeline**. **Nunca** use *Full refresh* nas tabelas da bronze. |
| 5 | `notebooks/20_comparar_previsao_demanda` | Grava `gold.previsao_demanda`. Fica fora da pipeline, porque depende de backtest. |
| 6 | `notebooks/21_classificar_risco_ruptura` | Treina, registra no MLflow (`/Users/<seu e-mail>/projeto-erp-dti-risco`) e grava `gold.previsao_risco_ruptura`. Leva alguns minutos. |
| 7 | Testes de `sql/91` a `sql/95` | Ver a próxima seção. |

A cada **entrega nova** do ERP, repita os passos 3 a 7. Os notebooks 20 e 21 precisam rodar de novo depois de cada execução da pipeline. Se não rodarem, o `sql/93` acusa previsões com data de referência antiga.

`notebooks/15_backtest_fator_sazonal` só lê dados e mede o erro do fator sazonal. `notebooks/90_simular_entrega_incremental` roda a prova de escalabilidade no `estoque_teste`, depois do `sql/01_setup_estoque_teste.sql` e com a pipeline de teste.

## Testes

| Teste | Onde | Quando passa |
| --- | --- | --- |
| Unitários | `tests/`, rodando `pytest` na máquina local (Python 3.12, `pyspark` 3.5.1 e JDK 21) ou pelo notebook `10_testes_unitarios` | Sempre |
| `sql/90_testes_aceite.sql` | Contagens da bronze contra a extração | Entrega de 30/09/2026 |
| `sql/91_testes_invariantes_silver.sql` | Checagens `ops.dq_*`, chaves, cobertura e idempotência da silver | Qualquer entrega |
| `sql/92_testes_snapshot_2026-09-30.sql` | 59 números da silver | Só com a entrega de 30/09 vigente. Nas outras, responde "não se aplica". |
| `sql/93_testes_invariantes_gold.sql` | Grain, integridade, reconciliações, regras do risco, data de referência, LGPD e idempotência da gold, além das previsões | Qualquer entrega |
| `sql/94_testes_snapshot_gold_2026-09-30.sql` | Números da gold da entrega de 30/09 | Só com a entrega de 30/09 vigente |
| `sql/95_acerto_regra_risco.sql` | Precisão e recall da regra de classe de risco contra o que de fato aconteceu | Medição, sem aprovação ou reprovação |

Os testes de 90 a 94 terminam com `assert_true`: se algo falhar, a execução para e a mensagem lista as verificações que falharam. Para o `estoque_teste`, rode uma cópia do arquivo trocando a primeira linha por `USE CATALOG estoque_teste;`.

Na primeira vez que o `sql/91` e o `sql/93` rodam com uma entrega, a idempotência só registra a execução. Rode a pipeline e o teste de novo para comparar as duas.

## Como acrescentar um evento regional

Eventos (Círio, Semana Santa, festas locais) alimentam o fator sazonal do risco e o Calendário Regional. Acrescentar um evento é mudar dados, sem mexer no código:

1. Em `referencias/calendario/eventos.json`, acrescente **uma linha por ocorrência** (por ano):

   ```json
   {"evento_codigo": "cirio", "nome": "Círio de Nazaré", "tipo": "religioso", "abrangencia": "uf", "uf": "PA", "cd_sigla": null,
    "ano": 2027, "data_central": "2027-10-10", "confianca_data": "confirmada", "fonte": "2º domingo de outubro"}
   ```

   - `abrangencia`: `nacional` (com `uf` e `cd_sigla` nulos), `uf` (com `uf`) ou `cd` (com `cd_sigla` igual a `BEL`, `CAS`, `MAB` ou `STM`).
   - `confianca_data`: `confirmada`, `aproximada` ou `a_confirmar`. Uma data `a_confirmar` é estimativa: confira antes de apresentar como fato.
   - Feriados ficam em `referencias/calendario/feriados.json`, no formato `{"data", "nome", "uf"}`.
2. Faça commit e, no Databricks, **Pull** no Git folder.
3. Rode `notebooks/06_publicar_calendario` com uma **`versao` nova**, a data da revisão, em cada catálogo. Uma versão publicada não se edita: o notebook falha se você reaproveitar a versão. A silver usa sempre a maior.
4. Rode a pipeline. O fator sazonal é recalculado sozinho. Um evento só passa a afetar o risco quando tem ocorrências anteriores suficientes e efeito confirmado em pelo menos 2 categorias da UF.
5. Rode o `sql/93`.

Eventos de um único CD (`abrangencia = cd`) aparecem só na análise do Calendário Regional. Fazer um deles alimentar o risco é uma decisão que precisa ser registrada em `docs/DECISOES.md`.

## Documentação

| Arquivo | Conteúdo |
| --- | --- |
| `docs/LEIA-ME.md` e `docs/DICIONARIO_DE_DADOS.md` | A base original do ERP e suas armadilhas |
| `docs/CONTRATO_ENTREGA.md` | Como uma entrega do ERP chega ao Databricks, entregas completas e incrementais, e a prova de escalabilidade |
| `docs/DICIONARIO_SILVER.md` e `docs/DICIONARIO_GOLD.md` | Tabelas e colunas das camadas |
| `docs/DECISOES.md` | Cada decisão de projeto, com o porquê |
| `docs/QUALIDADE.md` | Como a qualidade é garantida e o resultado das checagens |
| `docs/LGPD.md` | Dados pessoais, mascaramento e acessos |
| `docs/evidencias/` | Consultas e prints usados na validação dos painéis |

## Licença

MIT. Ver `LICENSE`.
