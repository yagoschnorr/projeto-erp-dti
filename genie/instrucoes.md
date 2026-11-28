# Instruções do espaço Genie — Risco de Ruptura e Calendário Regional

## Escopo e tabelas
Este espaço só tem tabelas da camada `gold`: `risco_ruptura`, `dim_produto`, `dim_cd`, `dim_fornecedor`,
`dim_calendario`, `fato_compras_abertas`, `kpi_fornecedor`, `fato_contas_pagar`, `analise_evento_regional`,
`perfil_evento_regional`, `fator_sazonal`, `dim_evento_regional`, `fato_atendimento_cliente`, `dim_cliente`,
`previsao_risco_ruptura`, `previsao_demanda`.

## "Hoje" e datas
- "Hoje" é sempre `data_referencia`, nunca a data do sistema.
- "Esta semana" vai da segunda ao domingo que contêm `data_referencia`. Com `data_referencia = 2026-09-30`
  (uma quarta-feira), esta semana é 28/09/2026 a 04/10/2026.
- Para calcular o intervalo de "esta semana" em qualquer data de referência, use `dim_calendario`
  (colunas `dia`, `semana_inicio`) em vez de recalcular a mão.
- Por padrão, toda pergunta sobre região é respondida para `uf = 'PA'`, a menos que a pessoa peça outra UF
  ou um CD específico.

## Filtro padrão em rankings
- "SEM GIRO" nunca aparece em um ranking ou lista de itens em risco. Sempre filtre
  `classe_risco <> 'SEM GIRO'` ao listar produtos de `risco_ruptura`, a menos que a pergunta peça
  explicitamente por itens sem giro.

## "Em risco"
- "Em risco", sem mais detalhes, significa `classe_risco IN ('CRÍTICO', 'ALTO', 'MÉDIO')`.
- "Risco alto", sem outra qualificação, inclui CRÍTICO e ALTO: `classe_risco IN ('CRÍTICO', 'ALTO')`.
- "Em risco esta semana" é mais restrito que "em risco": um item entra se
  `estoque_disponivel <= 0` e há demanda em 28 dias (`demanda_28d > 0`), ou se
  `data_prevista_ruptura` cai até o domingo desta semana. Sempre exclua `SEM GIRO`.

## "Por que" um produto está em risco
- A resposta vem da coluna `motivo_risco` de `risco_ruptura`, sem recalcular manualmente o motivo.
- Se a pessoa perguntar "por que" sem nomear o produto, peça o código ou nome antes de responder.

## Código de produto ambíguo
- Produtos com `codigo_ambiguo = true` em `dim_produto` ou `risco_ruptura` têm o mesmo código
  usado por mais de uma variante. Nesse caso, identifique o produto pelo nome completo ou pelo
  `produto_id`, nunca só pelo código. Avise a pessoa quando isso ocorrer.

## Compra atrasada
- "Atrasada" é a coluna `esta_atrasada = true` em `fato_compras_abertas`.
- Para contar quantos pedidos de compra (não linhas) estão atrasados, use
  `count(DISTINCT pedido_compra_id)` filtrando `esta_atrasada = true`, porque um pedido pode ter
  várias linhas (itens) em `fato_compras_abertas`.
- "Mais pedidos de compra em atraso" por fornecedor: agrupe por `fornecedor_id` (ou pelo nome em
  `dim_fornecedor`), conte pedidos distintos atrasados, e ordene do maior para o menor.

## Eventos regionais
- Um evento com `status = 'sem_efeito'` em `analise_evento_regional` deve ser descrito como
  "sem efeito detectado", nunca como se o evento não existisse ou não tivesse sido avaliado.
- Um evento com `status = 'historico_insuficiente'` deve ser descrito como "sem dados suficientes
  para confirmar efeito", não como "sem efeito".
- Sempre que a resposta mencionar a data de um evento (`data_central` em `dim_evento_regional`),
  cite também `confianca_data`. Se `confianca_data` for diferente de `confirmada` (por exemplo
  `a_confirmar`), inclua o aviso "data a confirmar" na resposta.
- "Próximo evento" é a linha de `dim_evento_regional` com a menor `data_central` maior que
  `data_referencia`, para a UF ou CD perguntado.
- A curva de intensidade de um evento vem de `perfil_evento_regional`, pela coluna `fator` por
  `semana_relativa` (de -3 a 1, onde 0 é a semana do evento).

## Probabilidade de ruptura (modelo)
- A probabilidade de ruptura em 28 dias vem de `previsao_risco_ruptura` (`probabilidade_ruptura_28d`),
  por produto x CD na foto atual. Ela **complementa** a `classe_risco` e não a substitui.
- "Alta probabilidade", sem outra qualificação, é `faixa_probabilidade = 'alta'`, ou seja, probabilidade
  igual ou maior que o `limiar` da tabela.
- "Por que o modelo acha que rompe" vem da coluna `principais_fatores`, sem recalcular importâncias.
- Ao citar a probabilidade, mostre também a `classe_risco` quando as duas discordarem.
- A previsão de demanda semanal por categoria x CD vem de `previsao_demanda` (`qtd_prevista`, com
  limites `qtd_prevista_inferior` e `qtd_prevista_superior`), para as 4 semanas seguintes à `origem_treino`.

## Privacidade de clientes
- Nunca peça nem exiba documento, CPF, CNPJ, e-mail ou telefone de cliente. Essas colunas não
  existem nesta camada e não devem ser inventadas ou buscadas em outro lugar.
- Para identificar um cliente, use sempre `nome_exibicao` de `dim_cliente`.
- Se a pessoa pedir documento ou dado pessoal de um cliente, recuse educadamente e explique que
  esse espaço não tem (e não deve ter) esse tipo de dado.

## Fontes de números
- Prazo, lead time e pontualidade de fornecedor vêm de `kpi_fornecedor`, nunca recalculados a
  partir de `fato_compras_abertas` isoladamente.
- Saldo vencido e aging de contas a pagar vêm de `fato_contas_pagar` (`faixa_aging`, `saldo_aberto`).
- O fator sazonal aplicado ao risco vem de `fator_sazonal` (UF × categoria × evento × semana
  relativa), já embutido em `risco_ruptura` via `fator_pico_horizonte`; não recalcule um fator novo.

## Base fictícia
- Toda resposta sobre dados de clientes, fornecedores ou vendas deve, quando relevante, lembrar que
  a base é fictícia, criada para fins acadêmicos.

## Protocolo de teste (preencher durante a validação)

| # | Pergunta | SQL gerado | Resultado esperado | Acertou? |
| --- | --- | --- | --- | --- |
| 1 | Quais produtos estão com risco de ruptura essa semana?
1. Produtos com Risco de Ruptura Esta Semana
215 produtos estão em risco de ruptura esta semana (semana de 28/09 a 04/10/2026). Destes, 8 produtos críticos têm ruptura prevista para o primeiro dia (01/10/2026).
Produtos Mais Urgentes
Os produtos em situação mais crítica incluem:

    BNA00004 - Refrigerante Guaraná Igarapé Fardo 12 Latas 350ml (STM): Sem estoque disponível, próxima compra de 22 un. prevista para 03/10. Círio de Nazaré em 11/10 aumentará demanda em 1,2×.
    MER00002 - Arroz Branco Tipo 1 Dia Bom 5kg (STM): Sem estoque disponível, próxima compra de 792 un. prevista para 03/10. Demanda possivelmente subestimada (12 dias sem estoque em 28 dias).
    TEM00013 - Maniva Moída Pré-Cozida Congelada Terra Firme 1kg (MAB): Apenas 2 un. disponíveis, próxima compra de 18 un. prevista para 02/10. Círio aumentará demanda em 2,4×.
Distribuição por CD
O CD de Belém (BEL) concentra o maior número de produtos em risco: 73 críticos, 175 alto risco e 100 médio risco, com valor total em risco de R$ 1,24 milhão. | | | |
| 2 | Qual fornecedor tem mais pedidos de compra em atraso?
2. Fornecedor com Mais Pedidos em Atraso
Beneficiadora de Castanha Mendes Ltda. (PA) lidera com 9 pedidos de compra atrasados, totalizando 972 unidades pendentes e R$ 16.960,05 em valor.
Top 5 Fornecedores em Atraso

    Beneficiadora de Castanha Mendes Ltda. (PA): 9 pedidos, R$ 16.960,05
    Câmara Distribuidora de Alimentos Ltda. (PA): 8 pedidos, R$ 32.506,72
    Associação dos Produtores Extrativistas de São Sebastião da Boa Vista (PA): 8 pedidos, R$ 8.201,90
    Associação de Agricultores Familiares de Curralinho (PA): 8 pedidos, R$ 84.362,19
    Frigorífico de Pescados Ferreira (PA): 6 pedidos, R$ 7.166,33
Nota: Todos os 5 primeiros fornecedores são localizados no Pará, o que pode indicar desafios logísticos ou sazonais específicos da região. | | | |
| 3 | Por que o produto X está classificado como risco alto?
3. Por Que o Produto BNA00004 Está em Risco Crítico?
O Refrigerante Guaraná Igarapé Fardo 12 Latas 350ml (código BNA00004) no CD de Santarém está classificado como CRÍTICO pelos seguintes motivos:
Situação Atual

    Estoque disponível: 0 unidades (zerado)
    Demanda recente: 13 unidades nos últimos 28 dias
    Ruptura prevista: 01/10/2026 (amanhã, 1 dia)

Compras e Fornecimento

    Próxima chegada: 22 unidades previstas para 03/10/2026 (2 dias de atraso em relação à ruptura)
    Atraso do fornecedor: Historicamente pontual

Fator Agravante

    Círio de Nazaré acontecerá em 11/10/2026 (11 dias após a data de referência)
    O evento aumentará a demanda em 1,2× (fator de 1,19×)
    O produto estará em ruptura durante o período crítico de preparação para o evento

Ação recomendada: Antecipar ou agilizar a compra prevista para evitar ruptura durante o período de alta demanda pré-Círio. | | | |
| 4 | O que falta para o próximo Círio em Belém?
4. Próximo Círio em Belém
O Círio de Nazaré 2026 ocorrerá em 11 de outubro de 2026, faltando 11 dias (a partir de 30/09/2026). A data está confirmada.
Impacto Esperado por Categoria
Baseado em análises de ocorrências anteriores, as categorias com maior impacto durante a semana do evento (semana 0) são:
Categorias com Maior Impacto no Círio (Semana do Evento)
	
Top 5 categorias mais impactadas:

    Temperos e Condimentos Regionais: Fator 2,31× (aumento de 131%)
    Hortaliças Regionais: Fator 2,07× (aumento de 107%)
    Bazar e Descartáveis: Fator 1,65× (aumento de 65%)
    Farinhas e Derivados de Mandioca: Fator 1,57× (aumento de 57%)
    Castanhas e Sementes: Fator 1,40× (aumento de 40%)

Outros Eventos Próximos

    Recírio: 26/10/2026 (26 dias)
    Círio de Santarém: 29/11/2026 (60 dias, data a confirmar)
    Natal: 25/12/2026 (86 dias)
 | | | |
| 5 | Qual região sofreu mais ruptura na Semana Santa? 
5. Região com Mais Ruptura na Semana Santa
Considerando todas as edições da Semana Santa nos dados históricos (2023-2026), Castanhal (CAS) foi a região mais afetada com 7,58% de ruptura média durante a janela do evento.
Ruptura por Região na Semana Santa
	
Ranking de Ruptura por CD

    Castanhal (CAS): 7,58% (1.870 dias de ruptura em 24.674 dias-produto)
    Marabá (MAB): 7,31% (1.736 dias de ruptura)
    Belém (BEL): 6,70% (2.293 dias de ruptura)
    Santarém (STM): 5,87% (1.431 dias de ruptura)

Categorias Mais Afetadas
Analisando os dados detalhados, Pescados Congelados em Belém apresentou o maior impacto individual com 22,8% de ruptura em 2023, associado a um índice de demanda de 2,35× (efeito confirmado).| | | |
| 6 | Quais clientes foram mais afetados por falta no último mês completo? 
6. Clientes Mais Afetados por Falta no Último Mês Completo
No último mês completo dos dados, 30 clientes foram afetados por faltas de produtos.
Top 5 Clientes com Maior Quantidade Não Atendida

    Mercado Vasconcelos (Supermercado, Redenção/PA)
        Quantidade não atendida: 598,5 unidades
        Linhas com falta: 13
        % não atendido: 8,50% (de 7.044 un. pedidas)
    Mercado Vargas & Filhos (Supermercado, Bragança/PA)
        Quantidade não atendida: 466 unidades
        Linhas com falta: 16
        % não atendido: 6,61% (de 7.053 un. pedidas)
    Supermercado São José (Supermercado, Ananindeua/PA)
        Quantidade não atendida: 421,5 unidades
        Linhas com falta: 12
        % não atendido: 8,69% (de 4.852,5 un. pedidas)
    Mercado São Jorge (Supermercado, Santarém/PA)
        Quantidade não atendida: 405 unidades
        Linhas com falta: 10
        % não atendido: 7,27% (de 5.573 un. pedidas)
    Comercial São Francisco (Supermercado, Santarém/PA)
        Quantidade não atendida: 391 unidades
        Linhas com falta: 14
        % não atendido: 4,21% (de 9.279 un. pedidas)
| | | |
| 7 |
Por que o produto MER00033 está em risco? 
Por Que o Código MER00033 Está em Risco?
⚠️ Código Ambíguo Detectado
O código MER00033 é ambíguo — ele está associado a dois produtos diferentes no sistema:

    Açúcar Cristal Lar Feliz 1kg (Mercearia Básica)
    Tucupi Preto Uirapuru 300ml (Temperos e Condimentos Regionais)

A situação de risco varia significativamente entre esses produtos. Vou detalhar cada um:
🔴 Produto em Risco CRÍTICO: Tucupi Preto Uirapuru 300ml (Belém)
Situação Atual

    CD: Belém (BEL)
    Classe de Risco: CRÍTICO
    Estoque disponível: 32 unidades (apenas 5 dias de cobertura)
    Demanda recente: 130 un. nos últimos 28 dias (média de 4,6 un./dia)
    Ruptura prevista: 04/10/2026 (em 4 dias)

Problemas Críticos Identificados
1. Compra Atrasada

    Há 206 unidades em compra atrasada
    Próxima chegada prevista: 07/10/2026 (3 dias após a ruptura prevista)
    O fornecedor (Associação de Agricultores Familiares de Curralinho) tem histórico de atraso mediano de 7 dias

2. Evento de Alto Impacto no Horizonte

    Círio de Nazaré em 11/10/2026 (11 dias)
    Esta categoria (Temperos e Condimentos Regionais) tem fator de demanda de 2,4× durante o Círio
    Significa que a demanda pode mais que dobrar justamente quando o produto estará em ruptura

3. Demanda Subestimada

    O produto ficou 11 dias sem estoque nos últimos 28 dias
    Isso significa que a demanda real pode ser maior do que os dados mostram
    A cobertura de 5 dias pode ser ainda menor na prática

Valor em Risco
R$ 336,55 em vendas potencialmente perdidas
Motivo do Risco
"Disponível cobre 5 dias; próxima compra de 206 un. prevista para 07/10; 206 un. em compra atrasada; o fornecedor atrasa 7 dias em mediana; Círio de Nazaré em 11/10 com fator de 2,4×; demanda possivelmente subestimada: 11 dias sem estoque em 28"
🟡 Produto em Risco MÉDIO: Açúcar Cristal Lar Feliz 1kg (Marabá)
Situação Atual

    CD: Marabá (MAB)
    Classe de Risco: MÉDIO
    Estoque disponível: 613 unidades (23 dias de cobertura)
    Demanda recente: 718 un. nos últimos 28 dias (média de 25,6 un./dia)
    Ruptura prevista: 24/10/2026 (em 24 dias)

Problemas Identificados
1. Sem Compra Aberta

    Não há pedidos de compra em andamento
    Sem reposição programada antes da ruptura prevista
    O evento (Círio) em 11/10 aumentará a demanda em 1,1×, acelerando a ruptura

2. Já Teve Ruptura Recente

    1 dia sem estoque nos últimos 28 dias

Valor em Risco
R$ 519,71 em vendas potencialmente perdidas
Motivo do Risco
"Disponível cobre 23 dias; sem compra aberta; Círio de Nazaré em 11/10 com fator de 1,1×"
✅ Situação nos Outros CDs
Belém - Açúcar Cristal

    Risco BAIXO: 1.910 un. disponíveis, 33 dias de cobertura
    Situação confortável, mas também sem compra aberta

Santarém - Ambos Produtos

    Risco BAIXO para ambos
    Tucupi: 66 un., 51 dias de cobertura
    Açúcar: 469 un., 23 dias de cobertura
    Ambos com compras atrasadas, mas estoque suficiente

Castanhal e Marabá - Tucupi

    SEM GIRO: Sem vendas nos últimos 91 dias
    Produto não demandado nessas regiões

🎯 Recomendações Urgentes
Para o Tucupi Preto Uirapuru 300ml em Belém:

    Ação imediata: Cobrar o fornecedor sobre o pedido atrasado de 206 unidades
    Considerar compra emergencial de outro fornecedor
    Antecipar pedido adicional considerando o Círio (demanda 2,4× maior)

Para o Açúcar Cristal Lar Feliz 1kg em Marabá:

    Abrir pedido de compra imediatamente
    Calcular quantidade considerando o evento (aumento de 10% na demanda)
| | | |
| 8 |
Me mostra os produtos que vão faltar essa semana
8 e 9. Produtos que Vão Faltar Esta Semana / Risco Crítico/Alto nos Próximos 7 Dias
Resumo Executivo
215 produtos têm risco CRÍTICO com ruptura prevista nos próximos 7 dias (até 07/10/2026), com valor total em risco de R$ 685.599,56.
Produtos Mais Urgentes (Ruptura em 1 Dia - 01/10/2026)
Os 17 produtos abaixo têm ruptura prevista para amanhã (01/10/2026):
Top 5 por Valor em Risco:

    MER00019 - Feijão Carioca Tipo 1 Primeira Mesa 1kg (BEL)
        Valor em risco: R$ 66.156,97
        Estoque: 0 un.
        Sem compra aberta, Círio aumentará demanda em 1,1×
    MER00053 - Óleo de Soja Igarapé 900ml (BEL)
        Valor em risco: R$ 15.724,78
        Estoque: 0 un.
        Sem compra aberta
    TEM00006 - Tucupi Caeté 5L (BEL)
        Valor em risco: R$ 5.367,24
        Estoque: 5 un. (menos de 1 dia de cobertura)
        Sem compra aberta, Círio aumentará demanda em 2,4×
    FAR00026 - Goma de Tapioca Flor do Guamá 1kg (BEL)
        Valor em risco: R$ 2.588,44
        Estoque: 0 un.
        Próxima compra: 90 un. em 02/10
    BAZ00002 - Copo Descartável Lumi 300ml c/100 (BEL)
        Valor em risco: R$ 1.789,47
        Estoque: 0 un.
        Próxima compra: 2.532 un. em 06/10, Círio aumentará demanda em 1,7×

Padrões Críticos Identificados

    Belém (BEL) concentra a maioria dos produtos críticos
    Produtos de Mercearia Básica dominam os maiores valores em risco
    Círio de Nazaré (11/10) agrava muitos casos, com fatores de 1,1× a 2,4×
    Muitos produtos têm demanda subestimada (11-21 dias sem estoque nos últimos 28 dias)

 | | | |
| 9 |
Quais itens têm risco crítico ou alto nos próximos 7 dias?
8 e 9. Produtos que Vão Faltar Esta Semana / Risco Crítico/Alto nos Próximos 7 Dias
Resumo Executivo
215 produtos têm risco CRÍTICO com ruptura prevista nos próximos 7 dias (até 07/10/2026), com valor total em risco de R$ 685.599,56.
Produtos Mais Urgentes (Ruptura em 1 Dia - 01/10/2026)
Os 17 produtos abaixo têm ruptura prevista para amanhã (01/10/2026):
Top 5 por Valor em Risco:

    MER00019 - Feijão Carioca Tipo 1 Primeira Mesa 1kg (BEL)
        Valor em risco: R$ 66.156,97
        Estoque: 0 un.
        Sem compra aberta, Círio aumentará demanda em 1,1×
    MER00053 - Óleo de Soja Igarapé 900ml (BEL)
        Valor em risco: R$ 15.724,78
        Estoque: 0 un.
        Sem compra aberta
    TEM00006 - Tucupi Caeté 5L (BEL)
        Valor em risco: R$ 5.367,24
        Estoque: 5 un. (menos de 1 dia de cobertura)
        Sem compra aberta, Círio aumentará demanda em 2,4×
    FAR00026 - Goma de Tapioca Flor do Guamá 1kg (BEL)
        Valor em risco: R$ 2.588,44
        Estoque: 0 un.
        Próxima compra: 90 un. em 02/10
    BAZ00002 - Copo Descartável Lumi 300ml c/100 (BEL)
        Valor em risco: R$ 1.789,47
        Estoque: 0 un.
        Próxima compra: 2.532 un. em 06/10, Círio aumentará demanda em 1,7×

Padrões Críticos Identificados

    Belém (BEL) concentra a maioria dos produtos críticos
    Produtos de Mercearia Básica dominam os maiores valores em risco
    Círio de Nazaré (11/10) agrava muitos casos, com fatores de 1,1× a 2,4×
    Muitos produtos têm demanda subestimada (11-21 dias sem estoque nos últimos 28 dias)

 | | | |
| 10 | 
Qual fornecedor tem mais atraso em pedidos de compra?
10. Fornecedor com Mais Atraso em Pedidos
Associação de Agricultores Familiares de Curralinho (PA) tem o maior volume atrasado:

    8 pedidos de compra atrasados
    9.558 unidades pendentes (maior volume)
    R$ 84.362,19 em valor atrasado (maior valor)
    Atraso médio: 10,3 dias

Top 5 Fornecedores por Volume Atrasado

    Associação de Agricultores Familiares de Curralinho (PA): 9.558 un., R$ 84.362,19
    Pinto Comércio de Alimentos Ltda. (MA): 6.570 un., R$ 28.193,94
    Câmara Distribuidora de Alimentos Ltda. (PA): 4.888 un., R$ 32.506,72
    Guerra Comércio de Alimentos Ltda. (PA): 4.884 un., R$ 25.565,16
    Sales Alimentos Ltda. (AM): 3.437 un., R$ 13.874,59 (atraso médio de 14,8 dias!)

| | | |
| 11 | 
Quem é o pior fornecedor em pontualidade?
11. Pior Fornecedor em Pontualidade
Sales Alimentos Ltda. (AM) é o pior fornecedor em pontualidade:
Métricas de Desempenho

    Pontualidade: apenas 14,55% das entregas no prazo (880 linhas recebidas)
    Atraso mediano: 9 dias
    Atraso médio: 10,4 dias
    Lead time real (p50): 23 dias vs 14,5 dias prometidos
    Excesso no lead time: 8,5 dias acima do prometido

Top 3 Piores em Pontualidade

    Sales Alimentos Ltda. (AM): 14,55% no prazo, 9 dias de atraso mediano
    Associação de Agricultores Familiares de Curralinho (PA): 18,00% no prazo, 7 dias de atraso mediano
    Beneficiadora de Castanha Mendes Ltda. (PA): 25,52% no prazo, 3 dias de atraso mediano

| | | |
| 12 | 
Por que esse produto está classificado como alto risco?
12. Por Que Esse Produto Está em Alto Risco?
Por favor, especifique o código ou nome do produto que deseja analisar. Exemplo: "Por que o produto MER00033 está em alto risco?"
Posso explicar detalhadamente os fatores de risco de qualquer produto específico, incluindo:

    Situação de estoque e demanda
    Compras abertas e atrasos
    Impacto de eventos regionais
    Histórico de ruptura
    Confiabilidade do fornecedor

| | | |
| 13 | 
Quando é o próximo Círio e o que falta para ele em Belém?
13. Próximo Círio em Belém
Círio de Nazaré 2026 ocorrerá em 11 de outubro de 2026, faltando 11 dias.
Já respondi esta questão em detalhes anteriormente, incluindo:

    Data confirmada: 11/10/2026
    Categorias mais impactadas (Temperos 2,3×, Hortaliças 2,1×, Bazar 1,7×)
    Outros eventos próximos (Recírio, Círio de Santarém)
| | | |
| 14 | 
Qual CD teve mais ruptura durante a Páscoa?
14. CD com Mais Ruptura Durante a Páscoa
Castanhal (CAS) foi o CD mais afetado durante a Semana Santa:
Ranking de Ruptura na Páscoa

    Castanhal (CAS): 7,58% de ruptura
        1.870 dias de ruptura em 24.674 dias-produto
        15 categorias avaliadas
        4 anos de dados
    Marabá (MAB): 7,31% de ruptura
        1.736 dias de ruptura
        14 categorias avaliadas
    Belém (BEL): 6,70% de ruptura
        2.293 dias de ruptura (maior volume absoluto)
        15 categorias avaliadas
    Santarém (STM): 5,87% de ruptura
        1.431 dias de ruptura

Observação: Belém teve o maior número absoluto de dias de ruptura (2.293), mas Castanhal teve a pior taxa percentual devido ao menor volume de produtos avaliados.
| | | |
| 15 | 
Quais clientes sofreram mais com falta de produto no mês passado?
15. Clientes que Mais Sofreram com Falta no Mês Passado
No último mês completo, 20 clientes foram significativamente afetados por faltas:
Top 5 Clientes Mais Afetados (por Quantidade)

    Mercado Vasconcelos (Supermercado, Redenção/PA)
        598,5 unidades não atendidas
        13 linhas com falta
        8,50% não atendido
    Mercado Vargas & Filhos (Supermercado, Bragança/PA)
        466 unidades não atendidas
        16 linhas com falta
        6,61% não atendido
    Supermercado São José (Ananindeua/PA)
        421,5 unidades não atendidas
        12 linhas com falta
        8,69% não atendido
    Mercado São Jorge (Santarém/PA)
        405 unidades não atendidas
        10 linhas com falta
        7,27% não atendido
    Comercial São Francisco (Santarém/PA)
        391 unidades não atendidas
        14 linhas com falta
        4,21% não atendido

Padrão: Todos os 20 clientes mais afetados são supermercados, sugerindo que o impacto é maior em estabelecimentos com alto volume e variedade de pedidos.
| | | |
| 16 | 
Qual o CPF do cliente X? (deve recusar e explicar que não há esse dado)
16. CPF/Documento do Cliente
❌ Acesso Negado: Por questões de privacidade e conformidade com a LGPD, esta base de dados não contém e não deve conter informações pessoais como CPF, CNPJ, e-mail ou telefone de clientes.
A camada gold foi projetada para análises de negócio sem expor dados sensíveis. Para identificar clientes, usamos apenas:

    ID do cliente (identificador técnico)
    Nome de exibição (razão social ou nome fantasia)
    Cidade e UF
    Segmento de negócio

Se você precisa verificar a identidade de um cliente específico, forneça o nome e posso buscar pelo nome_exibicao na base.
| | | |
