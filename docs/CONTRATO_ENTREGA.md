# Contrato de entrega do ERP

Como cada entrega de dados do ERP (Odoo) chega ao Databricks para a pipeline `projeto-erp-dti-medalhao` processar. Qualquer entrega que siga este contrato entra pelo mesmo caminho, sem mudar código.

## Onde fica

Cada entrega é uma pasta no volume `erp_raw` do catálogo, em que a data é a **data de corte** do ERP:

```text
/Volumes/<catálogo>/bronze/erp_raw/
├── recebidos/<data_corte>/*.zip              zips como chegaram (entrada do notebook 00_receber_entrega)
└── extracao=<data_corte>/
    ├── manifesto.json
    └── desafio_estoque/<módulo>/<tabela>/*.parquet
```

- `<data_corte>` no formato `AAAA-MM-DD`.
- Um ou mais arquivos `.parquet` por tabela, com as colunas do contrato da bronze (`pipelines/projeto-erp-dti-medalhao/utilities/contratos_bronze.py`). Coluna fora do contrato vai para `_rescued_data` e acende a expectation `schema_conforme`.
- Módulos e tabelas: os 21 da extração inicial (`docs/DICIONARIO_DE_DADOS.md`). Uma tabela fica isolada na própria pasta; a bronze só lê arquivos de `<módulo>/<tabela>/`.

## Manifesto

Toda entrega tem um `manifesto.json` na raiz da pasta `extracao=<data_corte>/`:

```json
{"data_corte": "2026-09-30", "tipo": "completa", "observacao": "Extração inicial (3 zips)"}
```

| Campo | Obrigatório | Valores |
| --- | --- | --- |
| `data_corte` | sim | a mesma data do nome da pasta |
| `tipo` | sim | `completa` ou `incremental` |
| `observacao` | não | texto livre: origem, quem enviou, o que mudou |

- O nome do arquivo não começa com `_` nem `.`: o Spark ignora esses arquivos.
- Entrega sem manifesto falha a pipeline (checagem `ops.dq_extracao_com_manifesto`).

## Tipos de entrega

| Tipo | O que traz | Como a silver lê |
| --- | --- | --- |
| `completa` | o snapshot inteiro do ERP na data de corte | vira a nova base: o que não estiver nela deixou de existir |
| `incremental` | só registros novos ou alterados desde a entrega anterior; `stock_quant`, se vier, vem inteira | soma-se às entregas desde a última completa; fica a versão mais recente de cada `id` |

Tabelas de estado (`stock_quant`) usam só a extração mais recente que as contém.

## Regras

1. Uma entrega nunca é editada depois de recebida. Correção = nova entrega, com data de corte igual ou posterior.
2. A data de referência das métricas (o "hoje") é a data de corte da entrega mais recente (`projeto_erp.data_referencia = auto`).
3. Para receber uma entrega: copiar os zips para `recebidos/<data_corte>/` e rodar o notebook `notebooks/00_receber_entrega` com `data_corte` e `tipo`. Ele descompacta, grava o manifesto e confere que cada tabela tem pelo menos um parquet.

## Limite conhecido

Uma entrega incremental não representa exclusões. Isso é aceitável porque o Odoo arquiva registros (`active = false`) em vez de apagá-los; a exceção são rascunhos apagados, que só desaparecem na próxima entrega completa.
