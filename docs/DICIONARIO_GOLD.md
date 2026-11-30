# Dicionário de dados — camada gold (Etapas 11 a 13)

Tabelas criadas pelo Integrante 4. Os comentários abaixo são os mesmos gravados no catálogo (veja as colunas no Catalog Explorer). As demais tabelas da gold têm seus dicionários nos comentários do catálogo e nas decisões de `docs/DECISOES.md`.

## `gold.serie_demanda_semanal` (pipeline)

Série semanal de demanda por categoria × CD, base da previsão da Etapa 12. Materialized view criada por `transformations/gold/historico.py`; 195 semanas (02/01/2023 a 21/09/2026), 58 pares, 11.310 linhas.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| data_referencia | DATE | Data de referência da execução (o hoje das métricas). |
| semana_inicio | DATE | Segunda-feira que abre a semana. Chave com categoria_id e cd_id. Só entram semanas completas: semana_inicio mais 6 dias menor ou igual à data de referência. |
| categoria_id | LONG | Categoria do produto. Chave com semana_inicio e cd_id. |
| categoria | STRING | Nome da categoria. |
| cd_id | LONG | Centro de distribuição. Chave com semana_inicio e categoria_id. |
| cd_sigla | STRING | Sigla do CD: BEL, CAS, MAB ou STM. |
| qtd_pedida | DECIMAL | Quantidade pedida na semana, bonificação incluída. Zero nas semanas sem venda. |
| valor_pedido | DECIMAL | Subtotal pedido na semana, sem impostos, em R$. Zero nas semanas sem venda. |
| pct_dias_par_em_ruptura | DECIMAL | Fração, de 0 a 1, dos dias de produto e CD da categoria que fecharam a semana com estoque menor ou igual a zero. Nulo quando a categoria não tem estoque registrado no CD na semana. |
| evento_na_semana | BOOLEAN | Verdadeiro quando o dia central de algum evento da UF do CD cai na semana. Eventos de um único CD não entram. |

## `gold.risco_ruptura_historico` (pipeline)

Foto histórica de risco por produto × CD: features da foto, rótulos de ruptura nos 28 dias seguintes e a classe da regra atual. Base do modelo da Etapa 13. Materialized view criada por `transformations/gold/historico.py`; 318.464 linhas em 184 fotos (183 segundas-feiras mais a data de referência), das quais 309.390 com janela completa.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| data_referencia | DATE | Data de referência da execução (o hoje das métricas). |
| produto_id | LONG | Variante do produto. Chave com cd_id e data_foto. |
| cd_id | LONG | Centro de distribuição. Chave com produto_id e data_foto. |
| data_foto | DATE | Dia da foto, que representa o fim desse dia. Segundas-feiras desde a primeira foto, mais a data de referência. |
| eh_foto_atual | BOOLEAN | Verdadeiro na foto da data de referência, que ainda não tem rótulo. |
| categoria_id | LONG | Categoria do produto. |
| uf | STRING | UF do CD. |
| mes | INT | Mês da data da foto. |
| semana_ano | INT | Semana do ano da data da foto. |
| estoque_foto | DECIMAL | Estoque físico no fim do dia da foto, pelo razão. O reservado não tem histórico, então o físico faz o papel do disponível. |
| cobertura_dias | DECIMAL | Estoque da foto dividido pela demanda média diária projetada nos 28 dias seguintes. Nulo sem demanda projetada. |
| giro_91d | DECIMAL | Saídas por venda em 91 dias divididas pelo estoque médio diário em 91 dias. Nulo sem estoque médio positivo. |
| dias_sem_estoque_28d | INT | Dias com estoque final menor ou igual a zero nos 28 dias até a foto. |
| demanda_28d | DECIMAL | Quantidade pedida nos 28 dias até a foto, com o dia da foto incluso. |
| demanda_91d | DECIMAL | Quantidade pedida nos 91 dias até a foto. |
| demanda_base_dia | DECIMAL | Demanda diária sem sazonalidade: demanda_28d dividida pela soma do fator diário nos mesmos 28 dias. Com fator ausente ou zero, a média simples. |
| desvio_dia_91d | DECIMAL | Desvio padrão amostral da demanda diária em 91 dias, com dias sem venda valendo zero. |
| cv_91d | DECIMAL | Desvio dividido pela demanda média diária de 91 dias. Nulo sem demanda média positiva. |
| razao_28d_91d | DECIMAL | Demanda média diária de 28 dias dividida pela de 91 dias. |
| dias_desde_ultima_venda | INT | Dias entre a foto e o último dia com pedido do par. |
| qtd_a_receber | DECIMAL | Quantidade em compras abertas na foto: pendente atual mais o que foi recebido depois da foto, em pedidos aprovados até a foto. Cancelado nunca conta. |
| qtd_compra_atrasada | DECIMAL | Parte de qtd_a_receber em linhas com dia previsto anterior à foto. |
| linhas_abertas | INT | Linhas de compra abertas na foto. |
| dias_ate_proxima_chegada | INT | Dias entre a foto e a primeira chegada esperada, ajustada pelo atraso do fornecedor até a foto. Nulo sem compra aberta. |
| qtd_a_receber_sobre_demanda | DECIMAL | qtd_a_receber dividida por demanda_28d. Nulo sem demanda em 28 dias. |
| atraso_mediano_dias | DECIMAL | Mediana do atraso, em dias, dos recebimentos do fornecedor principal até a foto. Sem histórico, a mediana de todos os fornecedores. |
| pct_no_prazo | DECIMAL | Fração, de 0 a 1, dos recebimentos do fornecedor principal até a foto feitos no prazo. Nulo sem histórico. |
| lead_time_p50_dias | DECIMAL | Mediana dos dias entre a aprovação do pedido e o recebimento, do fornecedor principal até a foto. Nulo sem histórico. |
| fator_semana_1 | DECIMAL | Média do fator sazonal nos dias 1 a 7 depois da foto, com as versões do fator conhecidas até a foto. 1 sem evento ativo. |
| fator_semana_2 | DECIMAL | Média do fator sazonal nos dias 8 a 14. |
| fator_semana_3 | DECIMAL | Média do fator sazonal nos dias 15 a 21. |
| fator_semana_4 | DECIMAL | Média do fator sazonal nos dias 22 a 28. |
| fator_medio_horizonte | DECIMAL | Média dos quatro fatores semanais. |
| evento_no_horizonte | BOOLEAN | Verdadeiro quando há evento ativo nos 28 dias seguintes à foto. |
| dias_ate_evento | INT | Dias entre a foto e o dia central do evento ativo de maior efeito no horizonte. Nulo sem evento. |
| rompe_28d | BOOLEAN | Rótulo: o estoque final ficou menor ou igual a zero em algum dia dos 28 seguintes à foto. Nulo sem janela completa. |
| faixa_ruptura | STRING | Rótulo: ATÉ 7 DIAS, 8 A 14 DIAS ou 15 A 28 DIAS até a primeira ruptura, ou NÃO ROMPE. Nulo sem janela completa. |
| primeiro_dia_ruptura | DATE | Primeiro dos 28 dias seguintes com estoque final menor ou igual a zero. Nulo quando não rompe ou sem janela completa. |
| janela_completa | BOOLEAN | Verdadeiro quando existem os 28 dias seguintes à foto, e o rótulo é conhecido. |
| classe_risco | STRING | Classe da regra atual aplicada à foto: SEM GIRO, CRÍTICO, ALTO, MÉDIO ou BAIXO. O critério de ponto de pedido não se aplica, porque o ponto de pedido guarda o valor do corte. |
| data_prevista_ruptura | DATE | Primeiro dia dos 28 seguintes em que o estoque projetado fica negativo. Nulo sem ruptura prevista. |

## `gold.previsao_demanda` (notebook 20, fora da pipeline)

Previsão de demanda semanal por categoria × CD para as 4 semanas seguintes à origem de treino, pelo método com melhor WAPE no backtest (fator_da_gold: média das 4 semanas anteriores × fator sazonal da versão vigente). 232 linhas, semanas de 28/09 a 19/10/2026.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| data_referencia | DATE | Data de referência da entrega vigente, não a data de hoje. |
| semana_inicio | DATE | Segunda-feira da semana prevista; a previsão cobre 4 semanas após a origem de treino. |
| categoria_id | BIGINT | Categoria do produto (dim_produto). |
| cd_id | BIGINT | Centro de distribuição (dim_cd). |
| qtd_prevista | DOUBLE | Quantidade prevista de venda na semana pelo método escolhido no notebook. |
| qtd_prevista_inferior | DOUBLE | Limite inferior: previsto × percentil 10 da razão previsto/real observada no backtest do método. |
| qtd_prevista_superior | DOUBLE | Limite superior: previsto × percentil 90 da mesma razão. |
| metodo | STRING | Método da previsão; fator_da_gold = média das 4 semanas anteriores × fator sazonal da versão vigente na origem. |
| origem_treino | DATE | Última semana completa usada como origem de treino e ponto de partida da previsão. |

## `gold.previsao_risco_ruptura` (notebook 21, fora da pipeline)

Probabilidade de ruptura em 28 dias por produto × CD na foto atual, pelo modelo treinado no notebook (HistGradientBoosting; AUC-PR 0,51–0,56 nos 3 cortes, prevalência 0,20–0,25). 1.807 linhas: 676 alta, 492 média, 639 baixa. Complementa a classe_risco e não a substitui.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| data_referencia | DATE | Data de referência da entrega vigente, não a data de hoje. |
| produto_id | BIGINT | Variante do produto. Chave com cd_id. |
| cd_id | BIGINT | Centro de distribuição. Chave com produto_id. |
| probabilidade_ruptura_28d | DOUBLE | Probabilidade, de 0 a 1, de o estoque físico zerar em até 28 dias a partir da foto atual. |
| faixa_probabilidade | STRING | alta quando a probabilidade passa o limiar; media a partir da metade dele; baixa abaixo disso. |
| principais_fatores | STRING | Texto com as três variáveis de maior importância por permutação global e os valores da linha. |
| modelo | STRING | Modelo: logistic_regression ou hist_gradient_boosting. |
| versao_modelo | STRING | Versão do modelo; muda quando o notebook roda com nova entrega e o modelo é retreinado. |
| limiar | DOUBLE | Limiar escolhido na validação do último corte: maior precisão com recall de ao menos 70%. |
