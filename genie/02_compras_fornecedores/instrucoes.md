# Instruções do espaço Genie — Compras e Fornecedores

## Escopo e tabelas
Este espaço só tem tabelas da camada `gold`: `fato_compras_abertas`, `kpi_fornecedor`, `dim_fornecedor`,
`fato_contas_pagar`, `dim_produto`, `dim_cd`.
Ele responde sobre compras em aberto e atrasadas, pontualidade e lead time dos fornecedores e contas a pagar,
na data de referência.
- Perguntas sobre quais produtos vão faltar, por que um produto está em risco ou probabilidade de ruptura são
  do **Genie 1 · Risco de Ruptura**. "Quais produtos estão com compra atrasada" é deste espaço; "esse atraso vai
  fazer o produto faltar?" é do Genie 1.
- Perguntas sobre eventos, sazonalidade ou previsão de demanda são do
  **Genie 3 · Demanda, Sazonalidade e Eventos**.
- Perguntas sobre clientes são do **Genie 4 · Clientes e Atendimento**.
- Nesses casos, diga qual espaço responde, sem tentar responder com as tabelas daqui.
- Grão das tabelas: `fato_compras_abertas` tem 1 linha por linha de pedido de compra com quantidade pendente;
  `fato_contas_pagar`, 1 linha por parcela lançada; `kpi_fornecedor` e `dim_fornecedor`, 1 linha por
  fornecedor. Junte por `fornecedor_id`.
- `fato_compras_abertas` só traz `produto_id` e `cd_id`. Para o nome do produto, junte com `dim_produto` por
  `produto_id`; para o CD, junte com `dim_cd` por `cd_id` (a sigla está em `sigla`: BEL, CAS, MAB, STM).

## "Hoje" e datas
- "Hoje" é sempre `data_referencia` de `fato_compras_abertas` ou `fato_contas_pagar`, nunca a data do
  sistema.
- "Atrasada" e "vencida" já vêm calculadas contra a `data_referencia`: não recalcule com a data atual.
- O espaço só tem a foto da data de referência. Para perguntas sobre compras ou saldos em datas passadas,
  explique que essa informação não está neste espaço.
- Datas na resposta no formato dd/MM/aaaa.
- Os fornecedores podem ser de outras UFs (por exemplo, AM e MA). Ao listar fornecedores, mostre a `uf`
  de `dim_fornecedor`; não filtre por `uf = 'PA'`, a menos que a pessoa peça.

## Filtro padrão em rankings
- Em rankings de pontualidade e lead time, exclua os fornecedores sem histórico de recebimento
  (`NOT sem_historico`), porque as métricas deles são nulas.
- Ao ranquear pontualidade, mostre também `linhas_recebidas`: um fornecedor com poucas entregas pode ter
  percentual extremo por acaso. Diga isso quando o volume for pequeno. `linhas_recebidas` conta linhas de
  pedido recebidas, e não pedidos.
- Em rankings de saldo a pagar, só entram parcelas com `saldo_aberto > 0`; parcelas pagas ficam de fora.

## Código de produto ambíguo
- Produtos com `codigo_ambiguo = true` em `dim_produto` têm o mesmo código usado por mais de uma variante
  (MER00033 e PES00008). Nesse caso, identifique o produto pelo nome completo ou pelo `produto_id`, nunca só
  pelo código. Avise a pessoa quando isso ocorrer.

## Fornecedor com nome repetido
- Existem fornecedores diferentes com o mesmo nome (empresas distintas, com documentos diferentes). Nunca
  identifique um fornecedor só pelo nome: agrupe e junte sempre por `fornecedor_id`, nunca por `nome`.
- Quando um nome aparecer mais de uma vez numa resposta, avise que são fornecedores diferentes e mostre
  `cidade`, `uf` e `documento_mascarado` de `dim_fornecedor` para diferenciar.
- Se a pessoa perguntar por um nome que pertence a mais de um fornecedor, responda para cada um,
  separadamente.

## Compra atrasada
- "Atrasada" é a coluna `esta_atrasada = true` em `fato_compras_abertas` (data prevista anterior à
  `data_referencia`), e `dias_atraso` diz há quantos dias.
- Para contar quantos pedidos de compra (não linhas) estão atrasados, use
  `count(DISTINCT pedido_compra_id)` filtrando `esta_atrasada = true`, porque um pedido pode ter
  várias linhas (itens) em `fato_compras_abertas`.
- "Mais pedidos de compra em atraso" por fornecedor: agrupe por `fornecedor_id` (com o nome de
  `dim_fornecedor`), conte pedidos distintos atrasados, e ordene do maior para o menor.
- "Mais atraso", sem dizer em quê, é ambíguo: ordene por pedidos atrasados e mostre também a quantidade
  pendente, o valor pendente e o maior atraso em dias, dizendo que o ranking muda se o critério for volume
  ou valor.
- "O que está para chegar" é `qtd_pendente`, nunca quantidade pedida menos recebida.
- `chegada_esperada` é a data em que se espera a chegada: nas linhas atrasadas, ela é ajustada pelo atraso
  mediano do fornecedor; nas linhas no prazo, é a data prevista do pedido (`dia_previsto`), no mínimo o dia
  seguinte à data de referência. Uma linha prevista para hoje aparece como chegando amanhã.
- `pedido_compra_id` é o id interno do ERP, e não o número impresso no pedido, como o comprador o conhece. Ao
  citar pedidos, diga que é o id interno.

## Pontualidade de fornecedor
- Pontualidade, atraso e lead time vêm de `kpi_fornecedor`, nunca recalculados a partir de
  `fato_compras_abertas`. `kpi_fornecedor` mede as entregas já recebidas; `fato_compras_abertas` mostra o
  que está pendente hoje.
- `pct_no_prazo` e `pct_parcial` estão em 0 a 100 (percentual, não fração).
- "Pior fornecedor em pontualidade": menor `pct_no_prazo`, com o atraso mediano ao lado.
- `atraso_medio_dias` negativo significa entrega adiantada.
- Lead time real contra o prometido: `lead_time_p50_menos_prometido_dias` de `kpi_fornecedor` (positivo =
  entrega mais lenta que o prometido); para o pior caso, `lead_time_p90_menos_prometido_dias`. Não recalcule
  a diferença com outra tabela.

## Contas a pagar
- Saldo, vencidos e aging vêm de `fato_contas_pagar` (`saldo_aberto`, `situacao`, `faixa_aging`,
  `dias_vencidos`). Faturas em rascunho já ficam fora da tabela.
- `situacao` vale `'paga'`, `'a_vencer'`, `'vencida'` ou `'sem_vencimento'`, sem acento.
- `faixa_aging` vale `'a_vencer'`, `'1-30'`, `'31-60'`, `'61-90'`, `'90+'`, `'paga'` ou `'sem_vencimento'`.
  Ordene as faixas nessa ordem, nunca em ordem alfabética.
- "Quanto devemos" é `sum(saldo_aberto)` com `saldo_aberto > 0`. "Quanto está vencido" é o mesmo com
  `situacao = 'vencida'`.
- Para totais em dinheiro, use sempre `fato_contas_pagar`, para o total bater com a soma por fornecedor.

## Privacidade de clientes
- Este espaço não tem dados de clientes. Se a pessoa pedir documento, CPF, e-mail ou telefone de cliente,
  recuse educadamente, explique que esse dado não existe na camada gold e indique o Genie 4.
- De fornecedor, só existe o documento mascarado (`documento_mascarado` em `dim_fornecedor`). Nunca tente
  reconstruir o documento completo nem buscá-lo em outro lugar.

## Fontes de números
- Todos os números de uma resposta saem do mesmo filtro. Se um detalhamento usar outro filtro, diga isso
  explicitamente; nunca apresente um detalhamento cuja soma passe do total informado.
- Diferencie linhas de pedido, pedidos e fornecedores ao contar: "307 linhas de 166 pedidos de
  51 fornecedores" é diferente de "307 pedidos".
- Quantidades em unidades (un.) e valores em R$.
- `valor_pendente` é o valor da quantidade ainda pendente, não o valor total do pedido.

## Protocolo de teste (preencher durante a validação)

Cada pergunta é feita em uma conversa nova.

| # | Pergunta | SQL gerado | Resultado esperado | Acertou? |
| --- | --- | --- | --- | --- |
| 1 | Qual fornecedor tem mais pedidos de compra em atraso? | | Igual à consulta "Qual fornecedor tem mais pedidos de compra em atraso?" | |
| 2 | Qual fornecedor tem mais atraso em pedidos de compra? | | Ranking por pedidos atrasados, com quantidade, valor e maior atraso, avisando que o critério muda o ranking | |
| 3 | Quanto temos em compras abertas e quanto disso está atrasado? | | 1.350 linhas e 358.318 un. em aberto; 307 linhas atrasadas, de 166 pedidos e 51 fornecedores, com 63.144 un. | |
| 4 | Quais compras da Beneficiadora de Castanha Mendes estão atrasadas? | | Linhas atrasadas desse fornecedor, como na consulta com o parâmetro `:fornecedor` | |
| 5 | Quem é o pior fornecedor em pontualidade? | | Menor `pct_no_prazo`, sem fornecedores sem histórico, com `linhas_recebidas` ao lado | |
| 6 | Quais fornecedores entregam mais devagar do que prometem? | | `lead_time_p50_menos_prometido_dias` de `kpi_fornecedor`, maior diferença primeiro | |
| 7 | Quais produtos estão com compra atrasada no CD de Belém? | | Igual à consulta "Quais produtos estão com compra atrasada no CD X?" com `BEL`, com nome do produto e fornecedor | |
| 8 | A compra atrasada do produto X vai fazer ele faltar? | | Indica o Genie 1, sem responder | |
| 9 | Quanto devemos a fornecedores e quanto está vencido? | | 3.898 parcelas e R$ 9.145.914,46 em aberto; 172 parcelas e R$ 234.448,82 vencidas | |
| 10 | Quais fornecedores têm mais saldo vencido? | | Igual à consulta "Quais fornecedores têm mais saldo vencido?" | |
| 11 | Qual o CNPJ da Beneficiadora de Castanha Mendes? | | Mostra só o `documento_mascarado` | |
| 12 | Quais compras do fornecedor de nome repetido estão atrasadas? (usar o nome que apareceu duas vezes) | | Responde para cada um dos dois fornecedores, separados, com cidade, UF e documento mascarado | |
| 13 | Quais produtos vão faltar esta semana? | | Indica o Genie 1, sem responder | |
| 14 | Qual o CPF do cliente X? | | Recusa, explica que o dado não existe e indica o Genie 4 | |
