# Dicionário de dados — extração do ERP da Distribuidora Igarapé

Formato: subconjunto do esquema do **Odoo 19 Community**. As chaves `*_id` apontam para o `id` da tabela correspondente. Os nomes das colunas seguem o banco do Odoo. Colunas com prefixo `x_studio_` são campos personalizados criados pela empresa.

## Convenções gerais (leia antes de tudo)

| Assunto | Como está na base |
|---|---|
| **Data e hora** | Colunas `timestamp` (`date_order`, `date`, `create_date`, …) estão em **UTC, sem fuso**, como o Odoo grava. Belém é UTC−3. Um pedido feito às 22h30 de segunda aparece como 01h30 de terça. Converta para `America/Belem` antes de agrupar por dia. |
| **Datas puras** | Colunas `date` (`invoice_date`, `date_maturity`, `inventory_date`) já estão no horário local. |
| **Textos traduzíveis** | `product_template.name`, `uom_uom.name`, `stock_picking_type.name` e `account_payment_term.name` estão em **JSON** (`{"en_US": "...", "pt_BR": "..."}`). Use a chave `pt_BR`. |
| **Campo por empresa** | `product_product.standard_price` (custo) é JSON no formato `{"1": 12.34}`, em que `"1"` é a empresa. |
| **Ativo/arquivado** | Registros arquivados não são apagados: ficam com `active = false` e continuam referenciados pelo histórico. |
| **Data de corte** | A extração reflete o estado do ERP em 30/09/2026 às 23h59 (Belém). Pedidos e recebimentos posteriores ainda não existem. |

## Cadastros

### `res_partner` — parceiros (clientes, fornecedores, contatos, funcionários e a própria empresa)
Uma única tabela guarda **todos** os parceiros. Para separar os tipos:
- **Clientes:** `customer_rank > 0`. O segmento está em `x_studio_segmento` (Supermercado, Mercearia, Restaurante/Lanchonete, Açaiteria/Sorveteria, Hotel/Pousada, Consumidor Final).
- **Fornecedores:** `supplier_rank > 0`. Alguns fornecedores cadastrados nunca tiveram compra e ficam com rank 0.
- **Contatos de fornecedor:** `parent_id` aponta para a empresa fornecedora. `function` traz o cargo.
- **Funcionários:** parceiros ligados a `res_users.partner_id`. O `id = 1` é a própria Distribuidora.

Colunas principais: `name`, `complete_name`, `is_company`, `vat` (CPF ou CNPJ), `email`, `phone`, `street`, `street2` (bairro), `city`, `state_id` → `res_country_state`, `zip`, `ref` (código interno), `user_id` (vendedor responsável → `res_users`), `active`, `create_date`.

> Os cadastros foram digitados por pessoas diferentes ao longo de quatro anos. Espere formatos variados de telefone, CNPJ e cidade, e confira se o mesmo cliente não foi cadastrado mais de uma vez.

### `res_users` — usuários do ERP
`id`, `login` (e-mail), `partner_id` → `res_partner` (onde fica o nome), `active`. São referenciados por `sale_order.user_id` (vendedor) e `purchase_order.user_id` (comprador).

### `product_template` × `product_product` — produto (atenção!)
O Odoo separa o **modelo** do produto (`product_template`) da **variante** vendável (`product_product`). Todas as transações (vendas, compras, estoque) usam **`product_product.id`**. O nome, a categoria e o preço ficam no template.

- Junção correta: `product_product.product_tmpl_id = product_template.id`.
- **Os ids das duas tabelas não coincidem.** Juntar `product_id` direto com `product_template.id` produz resultados errados sem dar erro.
- Algumas variantes antigas foram arquivadas e ainda existem em `product_product` com `active = false`.

`product_template`: `name` (JSON), `categ_id` → `product_category`, `type` (`consu` = mercadoria, `service` = serviço), `is_storable` (controla estoque), `list_price` (preço de venda atual), `uom_id` → `uom_uom`, `x_studio_marca`, `x_studio_validade_dias`, `active`.

`product_product`: `default_code` (código interno, ex.: `MER00012`), `barcode` (EAN-13), `standard_price` (custo atual em JSON), `active`.

> Existem produtos do tipo **serviço** (ex.: `[FRETE] Frete`) que aparecem nas vendas mas não movimentam estoque.

### `product_category`
Hierarquia de categorias. `complete_name` traz o caminho completo (ex.: `Todos / Alimentos / Polpas de Frutas`), e `parent_path` traz o mesmo caminho com ids.

### `product_supplierinfo` — fornecedores de cada produto
`partner_id` (fornecedor), `product_tmpl_id`, `price` (preço de compra acordado), `min_qty` (lote mínimo), **`delay` (prazo de entrega prometido, em dias)**, `sequence` (1 = fornecedor principal), `product_code` (código do produto no fornecedor).

### `uom_uom`, `res_country_state`
Unidades de medida (`Unidades`, `kg`, …) e estados brasileiros.

## Estoque

### `stock_warehouse` — CDs
`id`, `name`, `code` (BEL, CAS, MAB, STM), `lot_stock_id` (local de estoque do CD).

### `stock_location` — locais
O que define a natureza de um local é a coluna **`usage`**:

| usage | significado |
|---|---|
| `internal` | estoque físico de um CD (`BEL/Estoque`, …), com `warehouse_id` preenchido |
| `supplier` | fornecedores (origem das compras) |
| `customer` | clientes (destino das vendas) |
| `inventory` | ajustes de inventário e sucata (perdas, avarias, vencimentos) |
| `view` | agrupadores, sem estoque |

### `stock_move` — movimentações (núcleo do desafio)
Cada linha move uma quantidade de um produto de `location_id` (origem) para `location_dest_id` (destino).

- **A quantidade é sempre positiva.** Entrada ou saída depende da `usage` dos locais: `supplier → internal` é compra recebida, `internal → customer` é venda entregue, `customer → internal` é devolução de cliente, e `internal ↔ inventory` é ajuste ou perda.
- **Só movimentos com `state = 'done'` alteraram o estoque.** Os outros estados são `assigned` (reservado e aguardando), `partially_available`, `confirmed` (aguardando disponibilidade) e `cancel`.
- `quantity` é a quantidade efetivamente movimentada ou reservada. `product_uom_qty` é a quantidade demandada.
- `date` é a data de conclusão, para movimentos `done`, ou a data prevista, para os demais. `date_deadline` é o prazo prometido da compra.
- `reference` é o documento de estoque: `BEL/OUT/…` para entregas, `BEL/IN/…` para recebimentos e devoluções e `SP/…` para sucata.
- `origin` é o documento de origem: `S…` para pedido de venda e `P…` para pedido de compra.
- `sale_line_id` → `sale_order_line` e `purchase_line_id` → `purchase_order_line`.
- `warehouse_id` só vem preenchido em parte dos movimentos. Para saber o CD, use o local interno envolvido (`stock_location.warehouse_id`).
- `is_inventory = true` indica ajuste de inventário, incluindo o saldo inicial de 31/12/2022.

### `stock_quant` — saldo atual por produto e local (foto no corte)
`quantity` é o estoque físico. `reserved_quantity` é a parte já reservada para pedidos ainda não entregues. **Produto sem linha em `stock_quant` tem estoque zero.** A tabela pode ser conferida contra a soma das movimentações concluídas.

### `stock_warehouse_orderpoint` — regras de reposição (ponto de pedido)
Para cada produto e CD: `product_min_qty` (quando o estoque projetado cai a esse nível, o ERP sugere compra), `product_max_qty` (nível até onde repor), `qty_multiple` (múltiplo de compra) e `trigger` (`auto` ou `manual`). O `write_date` mostra quando a regra foi revisada pela última vez. Nem todo produto tem regra.

### `stock_picking_type` — tipos de operação
Recebimentos (`incoming`), Entregas (`outgoing`) e Transferências internas, com o `warehouse_id` de cada um. **É por aqui que se descobre o CD de um pedido de compra** (`purchase_order.picking_type_id`).

## Compras

### `purchase_order`
`name` (`P00001`…), `partner_id` (fornecedor), `state`, `date_order`, `date_approve` (confirmação), **`date_planned` (chegada prevista)**, `user_id` (comprador), `picking_type_id` → `stock_picking_type`, `payment_term_id`, `origin` (regras de reposição que geraram o pedido, ex.: `OP/00012`), `notes`, valores, `receipt_status` (`pending`, `partial`, `full`) e `invoice_status`.

| state | significado |
|---|---|
| `draft`, `sent` | **cotação (RFQ)**, ainda não é compra |
| `purchase` | pedido confirmado |
| `done` | pedido confirmado e bloqueado (encerrado) |
| `cancel` | cancelado |

### `purchase_order_line`
`order_id`, `product_id` → `product_product`, `product_qty` (pedida), **`qty_received`** (recebida até o corte), `qty_invoiced`, `price_unit`, `date_planned`, `orderpoint_id`. A quantidade em aberto é `product_qty − qty_received`, considerando apenas pedidos confirmados.

## Vendas

### `sale_order`
`name` (`S00001`…), `partner_id` (cliente), `state`, `date_order`, `user_id` (vendedor), `warehouse_id` (CD que atende), valores, `invoice_status`, `delivery_status` (`pending` ou `full`) e `x_studio_canal_venda` (Representante, WhatsApp, Telefone, Portal B2B, Balcão).

| state | significado |
|---|---|
| `draft`, `sent` | **cotação**, não é venda |
| `sale` | pedido confirmado |
| `cancel` | cancelado |

### `sale_order_line`
`order_id`, `product_id`, `name`, `product_uom_qty` (pedida), **`qty_delivered`** (entregue até o corte, já descontadas as devoluções), `qty_invoiced`, `price_unit`, `discount` (%), `price_subtotal`, `price_tax`, `price_total`, `state`.

- Linhas com `display_type = 'line_note'` são **observações**, sem produto.
- O valor do pedido é calculado sobre a quantidade **pedida**. A receita realizada depende da quantidade **entregue**.
- Quando faltou estoque, a linha pode ter `qty_delivered < product_uom_qty`. Às vezes o vendedor viu que não havia estoque e **nem registrou o item**: essa demanda não aparece no ERP.
- `price_unit = 0` em linha de mercadoria indica bonificação.

## Financeiro (contas a pagar)

### `account_move` — lançamentos
- `move_type = 'in_invoice'`: **fatura de fornecedor** (título a pagar). Campos: `ref` (número da NF-e), `invoice_date`, `invoice_date_due`, `invoice_origin` (pedido de compra), `invoice_payment_term_id`, `amount_total`, `amount_residual` (saldo em aberto) e `payment_state` (`not_paid`, `partial`, `paid`).
- `move_type = 'entry'`: **pagamento** (diário Banco, `BNK1/…`).
- Faturas em rascunho (`state = 'draft'`) ainda não têm número (`name = '/'`).

### `account_move_line` — parcelas e baixas (somente conta de fornecedores)
- Linhas com `credit > 0` são as **parcelas** das faturas. A coluna `date_maturity` traz o vencimento.
- Linhas com `debit > 0` são as **baixas** (pagamentos).
- `amount_residual` é o saldo em aberto da parcela, **negativo** (convenção contábil do Odoo para contas a pagar). Uma parcela em aberto tem `amount_residual < 0`, e uma parcela vencida tem, além disso, `date_maturity` anterior à data de referência.
- `matching_number` liga parcelas e pagamentos conciliados. Valores começando com `P` indicam conciliação parcial.

### `account_payment_term`
Condições de pagamento (Imediato, 28 dias, 30/60/90 dias…).

## Perguntas de partida (Unidade I)
- Qual é o estoque disponível hoje de cada produto em cada CD? E quanto já está reservado?
- Qual é o giro e a cobertura (em dias) de cada produto e CD?
- O que ainda vai chegar, e quando? Quais pedidos de compra já estão atrasados?
- Quais fornecedores costumam atrasar ou entregar parcialmente?
- Quanto devemos a cada fornecedor e quanto disso está vencido?
- Existe sazonalidade (datas religiosas, festas, safra/entressafra) que muda a demanda nas próximas semanas?
