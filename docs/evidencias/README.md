# Validação dos 5 pares — Dashboard de Risco de Ruptura

Referência: 30/09/2026. Conferido direto na camada silver.

| Par | Produto | CD | Classe | Disponível | Dem. 28d | A receber | Próx. chegada | Ruptura prevista | Valor em risco |
|---|---|---|---|---|---|---|---|---|---|
| 1 | BAL00002 | CAS | CRÍTICO | 0 | 244 | 0 | — | 01/10 | R$ 23.344,05 |
| 2 | BAZ00035 | MAB | CRÍTICO | 24 | 799 | 612 | 03/10 (300 un.) | 01/10 | R$ 2.607,52 |
| 3 | BAL00003 | CAS | CRÍTICO | 0 | 381 | 270 | 02/10 (atrasada) | 01/10 | R$ 4.362,87 |
| 4 | POL00012 | BEL | ALTO | 1888 | 5903 | 1530 | 03/10 (1530 un.) | 15/10 | R$ 45.935,28 |
| 5 | MER00094 | BEL | MÉDIO | 4906 | 6131 | 0 | — | 23/10 | R$ 7.889,93 |
| 6 | MER00001 | BEL | BAIXO | 5842 | 7137 | 5508 | 02/10 (5508 un.) | — | R$ 0,00 |

**O que cada par prova:**
- 1: disponível zerado, sem compra aberta → CRÍTICO.
- 2: disponível positivo, mas insuficiente → CRÍTICO.
- 3: há compra aberta, mas chega depois da ruptura prevista → continua CRÍTICO.
- 4: compra chega (1530 un.), mas ruptura persiste nas semanas 3–4 (efeito do Círio) → ALTO.
- 5: ruptura em 23 dias, sem compra aberta → MÉDIO.
- 6: disponível abaixo do ponto de pedido, mas com compra aberta chegando → não vira MÉDIO, fica BAIXO.

**Resultado da conferência:** todas as colunas de estoque disponível, demanda de 28 e 91 dias, quantidade a receber, próxima chegada e estoque projetado das 4 semanas bateram entre `risco_ruptura` e a silver, em todos os 6 pares (diferenças ≤ 0,07, por arredondamento). A classificação das 2.492 linhas do mart bate 100% com a regra do plano (261 CRÍTICO, 453 ALTO, 308 MÉDIO, 893 BAIXO, 577 SEM GIRO).