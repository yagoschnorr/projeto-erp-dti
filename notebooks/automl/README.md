# Experimento AutoML de previsão de demanda

Notebooks e referência do experimento AutoML Forecasting do Databricks (`demanda_previsao`), copiados aqui para o repositório para o time.

## Resumo do experimento

- **Fonte**: `gold.serie_demanda_semanal` (11.310 linhas, 58 pares categoria × CD, semanas de 02/01/2023 a 21/09/2026).
- **Configuração**: target `qtd_pedida`, frequência semanal, horizonte 4 semanas, feriados do Brasil (`country_code = BR`), métrica primária `val_smape`, compute serverless.
- **Experimento MLflow**: `demanda_previsao`, id `2874574618943095`, criado na UI em 30/11/2026 (a API de criação do Forecast estava em preview e retornava 403). No workspace de origem o experimento fica em `databricks_automl/demanda_previsao` (pasta pessoal; por isso a cópia aqui).
- **Duração**: ~14 min, status SUCCESS.

## Identificadores escolhidos (atenção)

O AutoML foi configurado com `categoria` (**nome** da categoria, ex. `"Alcoólicas"`) + `cd_id` (bigint) — **não** `categoria_id`. O campeão (`MultiSeriesArimaModel`) chama as séries por **nome**, e a coluna de tempo vira `ds`. Qualquer payload/consumo do modelo precisa respeitar isso.

## Campeão

- **Modelo**: Multi-ARIMA (`MultiSeriesArimaModel`, pacote `databricks-automl-runtime` 0.2.20.14, pyfunc `python_model.pkl`, Python 3.10).
- **Run**: `7637f0bb21f648e1adc32ccd16506335`, `test_smape = 0,1498` **no protocolo próprio do AutoML** (holdout interno). Ele **não** foi avaliado no backtest de 10 origens usado para comparar os modelos do projeto (notebooks 20/22/23), então os números não são comparáveis diretamente.
- **Registro no Unity Catalog**: `estoque.models.previsao_demanda_automl` v1 (READY).

## Serving

- Endpoint de produção: `previsao_demanda_automl` (id `88d9797ab83c4c18ae2f75f9a92baff9`, CPU Small, scale-to-zero), servindo o campeão AutoML.
- O endpoint `previsao_demanda` (que servia o HistGB v2, WAPE 11,23%) foi **deletado** para liberar cota de endpoints do tier gratuito (limite de endpoints simultâneos; erro 429 ao criar o terceiro). O v2 segue registrado no UC (`estoque.models.previsao_demanda`, run `7299b2f6bdb948729d7014dbb7035ece`) — o redeploy é rápido se o time preferir voltar.
- Última semana da série: 21/09/2026 → horizontes h1–h4 = 28/09 a 19/10. Para prever além disso é preciso reexecutar o AutoML.

## Notebooks desta pasta

São os três *driver notebooks* gerados pelo AutoML (preprocessamento → ajuste → treinamento). Recebem a configuração por widgets (`tableName`, `experimentId`, `targetCol`, `timeCol`, `horizon`, `frequency`, `countryCode`, `identityCols` etc.) e chamam `databricks.automl.core.forecast`:

- `demanda_previsao-7e82-nb-preprocessing` — lê a tabela, roda o preprocessamento e grava os task values.
- `demanda_previsao-7e82-nb-tuning` — busca de hiperparâmetros dos candidatos.
- `demanda_previsao-7e82-nb-training` — treina o campeão no experimento.

Requisitos: `databricks-automl-runtime==0.2.20.14` (a primeira célula instala). Para reproduzir um experimento igual, o caminho mais simples é a UI (**Experiments > AutoML**), pois a criação via SDK do Forecast estava bloqueada no workspace de origem.

## Relação com os modelos do projeto

- Notebook `notebooks/22_modelo_previsao_demanda` — HistGB global v1 (WAPE 11,44%).
- Notebook `notebooks/23_busca_automl_previsao_demanda` — busca estilo AutoML manual (28 candidatos, experimento MLflow `projeto-erp-dti-previsao`, id `2874574618943092`, run pai `automl_busca_previsao` `032ea60c9f8348f6be8e8666175e81e7`); vencedor HistGB `max_leaf_nodes=15`, WAPE 11,23%, registrado como `estoque.models.previsao_demanda` v2.
- Decisão G19 em `docs/DECISOES.md`.
