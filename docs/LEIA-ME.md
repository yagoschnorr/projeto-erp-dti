# Base inicial — Desafio de Dados dti Digital × Databricks (CESUPA 2026.2)

**Tema:** Giro de Estoque e Ruptura, com Assistente de Consulta em Linguagem Natural

Esta pasta é a **extração bruta do ERP** de uma empresa fictícia, a **Distribuidora Igarapé Ltda.**, atacadista paraense de alimentos, bebidas, limpeza, higiene e produtos regionais (açaí, castanha, tucupi, maniva, pescados). Ela é o ponto de partida da sua **camada bruta (bronze)**.

- **ERP de origem:** formato de tabelas e colunas do **Odoo 19 Community** (um subconjunto). Os nomes são os do banco do Odoo, em inglês. Os conteúdos estão em português.
- **Período:** de 01/01/2023 a **30/09/2026** (data de corte da extração, 23h59 em Belém). O saldo inicial de estoque foi lançado em 31/12/2022, na implantação do sistema.
- **Operação:** 4 centros de distribuição (CDs): Belém (BEL), Castanhal (CAS), Marabá (MAB) e Santarém (STM).
- **Dados 100% fictícios.** Nomes, CPFs, CNPJs, e-mails, telefones, marcas e empresas foram gerados aleatoriamente. Mesmo assim, trate a base **como se fosse real** (veja a seção LGPD).

## Organização dos arquivos

Cada tabela é **um único arquivo `.parquet`**, dentro de uma pasta com o nome da tabela:

```
desafio_estoque/
├── cadastros/    res_partner, res_users, res_country_state, product_category, product_template,
│                 product_product, product_supplierinfo, uom_uom
├── compras/      purchase_order, purchase_order_line
├── estoque/      stock_warehouse, stock_location, stock_picking_type, stock_warehouse_orderpoint,
│                 stock_quant, stock_move
├── vendas/       sale_order, sale_order_line
├── financeiro/   account_move, account_move_line, account_payment_term
├── LEIA-ME.md
└── DICIONARIO_DE_DADOS.md
```

Volume aproximado: **1,57 milhão** de linhas de pedido de venda, **1,72 milhão** de movimentações de estoque, **248 mil** pedidos de venda, **54 mil** pedidos de compra, **268 mil** lançamentos de contas a pagar e **9,8 mil** parceiros (clientes, fornecedores e contatos).

## Como subir no Databricks (Free Edition)

1. Crie o schema e o volume (em um notebook SQL ou no editor SQL):

   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.desafio_estoque;
   CREATE VOLUME IF NOT EXISTS workspace.desafio_estoque.bruto;
   ```

2. Em **Catalog → workspace → desafio_estoque → bruto**, use **Upload to this volume** e envie os **3 arquivos `.zip`**. Todos descompactam na mesma pasta `desafio_estoque/`.

3. Descompacte dentro do próprio volume, em um notebook Python:

   ```python
   import zipfile, glob
   base = "/Volumes/workspace/desafio_estoque/bruto"
   for z in glob.glob(f"{base}/*.zip"):
       with zipfile.ZipFile(z) as f:
           f.extractall(base)
   ```

4. Leia cada tabela apontando para a pasta (ou para o arquivo):

   ```python
   df = spark.read.parquet("/Volumes/workspace/desafio_estoque/bruto/desafio_estoque/vendas/sale_order_line/")
   ```

   ```sql
   SELECT * FROM read_files('/Volumes/workspace/desafio_estoque/bruto/desafio_estoque/estoque/stock_move/', format => 'parquet') LIMIT 10;
   ```

## Antes de começar, leia o dicionário

O `DICIONARIO_DE_DADOS.md` descreve cada tabela, as colunas mais importantes e as **armadilhas típicas de um ERP real**: ids que não batem entre tabelas parecidas, datas em UTC, textos em JSON, movimentos sem sinal, cotações que não são vendas, entre outras. Ignorar essas armadilhas gera números errados no painel e respostas erradas no assistente.

A extração **contém problemas de qualidade de dados**, como acontece em qualquer empresa. Encontrar, medir e tratar esses problemas faz parte do desafio (item 8.3 da proposta). Documente o que encontrar.

## LGPD e privacidade (item 8.4 da proposta)

Mesmo sendo fictícios, estes campos simulam dados pessoais. Mascare ou anonimize esses campos na camada intermediária e restrinja o acesso no catálogo:

- `res_partner`: `name` (pessoas físicas e contatos), `vat` (CPF/CNPJ), `email`, `phone`, `street`, `street2`, `zip`, `function`
- `res_users`: `login` (e-mail do funcionário)

Nunca substitua estes dados por dados reais.
