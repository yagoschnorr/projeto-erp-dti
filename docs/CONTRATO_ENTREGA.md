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

## Prova: entrega incremental com clientes de outros estados

Feita em 07/11/2026 no catálogo `estoque_teste`, com a pipeline `projeto-erp-dti-medalhao-teste` (o mesmo código da principal, só `projeto_erp.catalogo` diferente) e o notebook `notebooks/90_simular_entrega_incremental`.

1. A entrega de 30/09 foi recebida no catálogo vazio pelo `00_receber_entrega`, a partir dos mesmos zips. Depois da primeira execução, o `sql/92_testes_snapshot_2026-09-30.sql` deu 59 de 59: a pipeline reconstruída do zero, com outro salt, chega aos mesmos números do `estoque`.
2. Uma entrega `incremental` de 31/10 foi criada só com `res_partner`: 4 clientes novos (Teresina-PI, Capanema no PR, `Macapa` sem acento no AP e uma "Cidade Inventada" no PA) e 1 cliente com o segmento alterado. Ela veio num parquet gravado pelo Spark (`part-00000-....snappy.parquet`), não com o nome da tabela: o contrato aceita qualquer `*.parquet` na pasta da tabela.
3. Na segunda execução, sem mudar código:

| Verificação | Resultado |
| --- | --- |
| Bronze | só `res_partner` (5 linhas) e `manifesto_extracao` (1) receberam dados; os arquivos já lidos não foram relidos |
| `silver.parametros_execucao` | data de referência 31/10, entrega mais recente 31/10, base 30/09 |
| `silver.parceiro` | 9.771 (9.767 + 4); o cliente alterado com o segmento novo e `_extracao = '2026-10-31'` |
| Cidades | Teresina-PI → 2211001 (Nordeste); Capanema no PR → 4104501, não o 1502202 do PA; `Macapa` → Macapá, 1600303 |
| Cidade inexistente | `cidade_reconhecida = false` e 1 linha em `ops.cidade_nao_reconhecida`; a pipeline segue |
| `silver.cliente` | 8.939: 8.936 no PA e 1 em cada um de AP, PI e PR |
| Demais 25 tabelas da silver | mesmas linhas da entrega de 30/09 |
| `sql/91` / `sql/92` | 98 verificações sem problema / snapshot "não se aplica" |

## Limite conhecido

Uma entrega incremental não representa exclusões. Isso é aceitável porque o Odoo arquiva registros (`active = false`) em vez de apagá-los; a exceção são rascunhos apagados, que só desaparecem na próxima entrega completa.
