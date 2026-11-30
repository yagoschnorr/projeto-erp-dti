# Decisões do projeto

Uma linha por decisão, com o porquê. As etapas são as do plano da silver (`PLANO_SILVER.md`). Quando uma decisão mudou um número do plano, o número correto está aqui.

## Arquitetura e escalabilidade

| Etapa | Decisão | Por quê |
| --- | --- | --- |
| 0 | Cada entrega do ERP é uma pasta `extracao=AAAA-MM-DD/` com um `manifesto.json` que diz se ela é `completa` ou `incremental` (`docs/CONTRATO_ENTREGA.md`). | Qualquer entrega entra pelo mesmo caminho, sem citar datas no código. Entrega sem manifesto para a pipeline. |
| 0 | A data de referência (o "hoje" das métricas) é a data de corte da entrega mais recente (`projeto_erp.data_referencia = auto`); uma data fixa reprocessa o passado. | Com `current_date()` o resultado mudaria a cada dia sem dado novo; com a data dos dados, a mesma entrada gera a mesma saída. |
| 0 | Cidades reconhecidas pela lista oficial de municípios do IBGE, por nome normalizado **e** UF, no lugar do de-para manual do plano geral. A lista é versionada no repositório (`referencias/ibge/`) e no volume. | Aceita clientes de qualquer estado sem manutenção. Pelo nome só, Capanema-PA e Capanema-PR se confundiriam. |
| 0 | Fuso por CD (`utilities/referencias.py`, `CDS`); o dia de cada fato é o dia no fuso do CD. Santarém usa `America/Santarem`. | 6,3% dos pedidos mudam de dia na conversão de UTC. Santarém tem o mesmo deslocamento de Belém em 2022–2026, mas o fuso próprio deixa o código certo se isso mudar. CD sem configuração usa `projeto_erp.fuso_padrao` e acende uma expectation. |
| 1 | A bronze aceita um ou mais parquets por tabela e só lê arquivos da pasta da própria tabela. | Entregas incrementais podem vir em vários arquivos; a guarda pelo caminho impede que `account_move_line` entre em `account_move`. |
| 3 | A silver é feita de **materialized views**, não de streaming tables. | A silver lê várias entregas e fica com a versão mais recente de cada `id`, além de juntar tabelas: isso exige recalcular, não só acrescentar. O "Full recompute" no grafo é o comportamento esperado. Os volumes cabem no serverless. |
| 3 | Ids do Odoo são as chaves (natural keys), sem surrogate keys; o município é o código IBGE. | As chaves já são estáveis e únicas no ERP. Surrogate keys só criariam um mapeamento a manter. |
| 3 | A UF se liga pela **sigla**, não por `uf_id`: `cd`, `municipio` e `parceiro` guardam `uf` (sigla). | `uf_id` é o id interno do ERP (`res_country_state`), que a lista do IBGE não conhece. A sigla é a chave comum às duas fontes e é o que aparece no painel. |
| 3 | Tabelas da silver com coluna `TIMESTAMP_NTZ` declaram `delta.feature.timestampNTZ = supported` em `table_properties`. | Sem a propriedade, a criação falha com `DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT`. |
| 12 | A prova de escalabilidade roda num catálogo separado, `estoque_teste`, com uma pipeline própria (`projeto-erp-dti-medalhao-teste`) apontando para o mesmo código. | Não toca no `estoque`. Trocar o catálogo da pipeline principal tiraria as tabelas do `estoque` da pipeline e poderia exigir full refresh da bronze. |

## Correções do plano geral (perfil de 26 e 27/10/2026)

| Etapa | Decisão | Por quê |
| --- | --- | --- |
| 2 | Deduplicação ordena por extração, `write_date` **quando existe** e hash da linha. | `write_date` não existe em 9 tabelas (`res_users`, `res_country_state`, `product_category`, `uom_uom`, `stock_warehouse`, `stock_location`, `stock_picking_type`, `account_move_line`, `account_payment_term`). O hash torna o desempate determinístico. |
| 8 | O que falta chegar de uma compra (`qtd_pendente`) soma `product_uom_qty` (`quantidade_demandada`) dos recebimentos pendentes, nunca pedida − recebida. | Nos movimentos de entrada pendentes `quantity` é 0. Pedida − recebida também contaria saldos cancelados (606.771,5 un.), que não vão chegar. |
| 5 | Cliente = `customer_rank > 0` **ou** tem pedido de venda: 9.036 cadastros. | 17 parceiros sem papel de cliente têm 18 pedidos; sem eles, esses pedidos ficariam sem cliente. |

## Regras de dados

| Etapa | Decisão | Por quê |
| --- | --- | --- |
| 5 | Golden record de cliente: cadastros com o mesmo documento viram um cliente, o cadastro mais antigo (`mapa_cliente`). 9.036 cadastros → 8.935 clientes. | 101 documentos têm 2 cadastros. O mais antigo é o critério estável; sem documento, o cadastro é o próprio cliente. |
| 5 | Pseudônimo do usuário pelo `usuario_id` (`Usuário <id>`), o mesmo em `parceiro.nome_exibicao` e `usuario.apelido`. Um parceiro com vários usuários usa o menor id. | Um único pseudônimo por pessoa em todas as tabelas. |
| 4 | Fornecedor principal de um modelo: menor `sequence`, nulos por último, desempate pelo id. | Exatamente 1 por modelo (gate `ops.dq_fornecedor_principal`); os 40 fornecedores só de catálogo estão como `sequence = 2`. |
| 4 | `codigo_ambiguo` só quando o mesmo código está em mais de um **modelo ativo** (2 códigos, 4 variantes). | 9 dos 11 códigos repetidos são variante arquivada + ativa do mesmo modelo, o que não é ambiguidade. |
| 3 | `categoria.secao` é o 2º nível do caminho; para categoria no 1º nível, o caminho inteiro. | Toda categoria tem seção, o que a expectation `secao_presente` garante. |
| 3 | `condicao_pagamento.descricao` usa o `pt_BR` do `note` quando ele é texto traduzível e o próprio `note` quando não é. | O campo vem nos dois formatos. |
| 6 | Movimento concluído com data fora do período (antes de `projeto_erp.inicio_operacao` ou depois da data de corte) tem a data trocada pela `write_date` e marcado com `data_corrigida` (90 movimentos). | Nos 1.623.637 concluídos válidos, `date = write_date` sempre. |
| 6 | O limite superior das datas é a data de corte da **entrega mais recente** (`extracao_mais_recente`), não a data de referência. Para movimentos não concluídos, o limite é o corte + 365 dias. | Com uma data de referência fixa no passado, movimentos válidos posteriores a ela seriam "corrigidos" ou parariam a pipeline. Movimentos pendentes podem ter data futura legítima. |
| 6 | Em `movimento_estoque`, os locais de origem e destino entram por left join. | Um local desconhecido não pode sumir com a linha em silêncio: a expectation `tipo_classificado` (`expect_or_fail`) para a pipeline. |
| 8 | Movimento com quantidade demandada negativa vai para a quarantine (`quantidade_demandada_negativa`). | 4 movimentos com `product_uom_qty` negativo e `quantity` 0, cada um com gêmeo positivo, inflavam o pendente de compra. **Números corretos:** `movimento_estoque` 1.715.361, quarantine 165 (71 + 90 + 4), pendente 358.318 un. em 1.350 linhas. O plano tinha 1.715.365, 161 e 358.246 un., inconsistente com as próprias 1.350 linhas. |
| 6 | `razao_estoque` tem chave `(movimento_id, cd_id)`: uma transferência entre CDs gera uma saída e uma entrada. | A soma por produto × local fecha com o `stock_quant` (gate `ops.dq_reconciliacao_estoque`). |
| 7, 8 | Linhas de observação e seção dos pedidos (`display_type` preenchido) saem de `item_venda` e `item_compra`. | Não são produtos. É um filtro de negócio, não quarantine, e está no comentário das tabelas. |
| 7 | Bonificação (mercadoria com preço 0) fica na silver com a flag `eh_bonificacao` e conta na demanda. | A mercadoria sai do estoque do mesmo jeito. |
| 9 | Fatura e parcela em rascunho ficam na silver com `eh_rascunho` e saem de saldos e vencidos; vencido é calculado na gold contra a data de referência. | Rascunho não é obrigação lançada. Calcular vencido na silver amarraria a tabela a um "hoje". |

## Qualidade e testes

| Etapa | Decisão | Por quê |
| --- | --- | --- |
| 4–9 | Expectations além das do plano: `tipo_operacao.codigo_conhecido`, `produto.tipo_conhecido`, `local_estoque.cd_do_local_interno`, `saldo_estoque.saldo_em_local_interno`, `regra_reposicao.minimo_ate_maximo`, `item_venda.entregue_ate_o_pedido`, `pedido_compra.cd_identificado`, `recebimento_compra.recebimento_com_item_de_compra`, `titulo_pagar.pedido_de_origem_encontrado`. | Cada uma pega um caso que mudaria a classificação ou uma junção numa entrega futura. Com a entrega de 30/09 todas passam. |
| 10 | `ops.dq_integridade` cobre 32 relações, mais que as listadas no plano. | Toda chave estrangeira da silver usada pela gold fica protegida. |
| 10 | `ops.dq_cidades` (até 1% não reconhecidas) e `ops.dq_cds_configurados` só registram, não param. | Uma cidade nova ou um CD novo não muda as métricas; a correção é de configuração (`APELIDOS_CIDADE`, `CDS`). |
| 11 | Testes divididos em invariantes (`sql/91`, qualquer entrega) e snapshot (`sql/92`, só quando a entrega de 30/09 é a vigente e a data de referência é 30/09). | As contagens fixas valem só para uma entrega; as regras valem sempre. |
| 11 | A idempotência é provada gravando, a cada execução do 91, linhas e uma impressão digital por tabela (soma de `xxhash64` das linhas) em `ops.impressao_silver`, e comparando com a execução anterior da mesma entrega e data de referência. | Mostra, linha a linha, que reexecutar a pipeline sem dado novo gera as mesmas tabelas. |
| 11 | O 91 confere que toda tabela do schema `silver` está em `ops.dq_unicidade`, ignorando as tabelas internas `__materialization_*` que o Databricks cria para as materialized views. | Uma tabela nova esquecida nas checagens faz o teste falhar. |
| 12 | Os testes 91 e 92 começam com `USE CATALOG estoque;` e usam nomes sem catálogo. Para o catálogo de teste, roda-se uma cópia com `USE CATALOG estoque_teste;`. | O editor de arquivos `.sql` não tem seletor de catálogo; o mesmo teste serve aos dois catálogos. |
| 12 | A entrega simulada é gravada com `write.mode("error")`. | O Spark Connect do serverless não aceita `errorifexists`; `error` faz o mesmo: falha se a entrega já existir, porque entrega não é editada. |

## LGPD e acesso

| Etapa | Decisão | Por quê |
| --- | --- | --- |
| 0 | Salt da pseudonimização numa tabela de uma linha, `ops.config_seguranca`, criada uma vez com `IF NOT EXISTS`; nunca no repositório. | Recriar mudaria todos os hashes. Detalhes em `docs/LGPD.md`. |
| 13 | A equipe tem `ALL PRIVILEGES` nos catálogos (e lê o salt); consumidores (`consumidores_projeto_erp_dti`) têm só `USE CATALOG` e `SELECT` no schema `gold`. | O Unity Catalog não tem negação por tabela; para uma equipe pequena que mantém a pipeline, isso é aceitável. Num ambiente real o salt iria para um secret scope. |
| 13 | Versão da lista do IBGE usada: 28/10/2026, com 5.571 municípios e 240 nomes que existem em mais de uma UF. | O plano citava 241 nomes, contados na cópia usada nos testes locais. |

## Camada gold

As etapas são as do plano da gold (`PLANO_GOLD.md`), com o prefixo G.

| Etapa | Decisão | Por quê |
| --- | --- | --- |
| G0 | O calendário de referência vai de 2023 a 2026: 43 feriados (39 nacionais) e 64 eventos em 16 códigos. O plano previa até 2027. | Combinado com o grupo: os eventos de 2027 eram quase todos estimativa. O custo é que uma entrega com data de referência a partir de 03/12/2026 faz `calendario_cobre_horizonte` parar a pipeline até os JSON serem estendidos e publicados com nova `versao`. |
| G0 | `conceicao_santarem` saiu do calendário. Fica só `cirio_santarem`. | O Círio de Santarém é o Círio de Nossa Senhora da Conceição (105ª edição em 26/11/2023); os dois eventos tinham a mesma data em 2024 a 2026 e contariam a mesma festa duas vezes na análise de Santarém. |
| G0 | `confianca_data`: `confirmada` é data verificada em fonte (em evento de vários dias, `data_central` é o dia de abertura ou o início da programação); `aproximada` é marco analítico sem dia oficial (férias de julho); `a_confirmar` é data ainda não verificada. | O fator sazonal é semanal, então importa o dia cair na semana certa. A confiança aparece no painel junto do evento. |
| G0 | Seguem `a_confirmar` 12 ocorrências: `expofac` 2023, 2025 e 2026; `expoama` 2023; `festejo_junino_maraba` 2023 a 2026; `saire` 2023; `cirio_santarem` 2024 a 2026. | Não houve fonte para essas datas. Eventos de CD só entram na análise por região, não no risco. |
| G1 | `dim_calendario` termina no dia 31/12 do ano do último feriado publicado (31/12/2026) e tem 1.462 linhas por UF, não as 1.827 do plano. | O plano manda terminar em `max(silver.feriado.dia)`, que é 25/12; terminar no fim do ano evita uma última semana sem calendário. As 1.827 linhas só valiam com o calendário até 31/12/2027. |
| G1 | `dim_calendario` tem duas colunas além das do plano: `ultimo_dia_do_calendario` e `uf_tem_feriado_estadual`. | Uma expectation avalia a linha e não aceita agregação. As duas colunas deixam `calendario_cobre_horizonte` e `uf_com_feriados_estaduais` serem checadas linha a linha. |
| G1 | `custo` e `preco_compra` ficam em `decimal(18,4)` na `dim_produto`, como na silver, e `prazo_prometido_medio_dias` em `decimal(9,2)`. | O plano manda valores em `decimal(18,2)`, mas preço unitário perde precisão com 2 casas e vira erro ao multiplicar por quantidade. |
| G1 | Em `dim_evento_regional`, evento nacional ou de UF só gera linha para UFs que têm CD; evento de CD só gera linha se a sigla existe em `silver.cd`. | O alvo da análise é onde a empresa opera. Um CD novo passa a receber os eventos nacionais e os da sua UF sem mudar código. |
| G1 | Em `dim_produto`, 4 produtos ficam sem fornecedor principal: Frete, Taxa de Entrega Expressa, Despesas Acessórias (serviços) e Produto de Teste (inativo). | Os 665 modelos que têm fornecedor cobrem tudo o que é comprado. Os 4 ficam fora do risco de ruptura por serem serviço ou inativos. |
| G2 | `fato_estoque_diario` tem 2.630.325 linhas no `estoque` (2.089 pares, de 31/12/2022 a 30/09/2026) e 2.695.084 no `estoque_teste` (até 31/10/2026). | O plano geral previa 2.630.325. A sondagem de 08/11 deu 2.635.656, feita nos parquets sem passar pela silver. O dia em UTC no lugar do dia local dá o mesmo 2.630.325, então a causa da diferença não foi encontrada; vale o valor reconstruído da silver. |
| G3 | Em `fato_compras_abertas`, o atraso mediano do fornecedor é arredondado para o inteiro mais próximo antes de somar à data de referência: `chegada_esperada = data_referencia + max(1, round(mediana))`. A mediana usa só recebimentos até a data de referência. | O plano manda somar a mediana, mas a mediana de dias inteiros pode ter meio dia e uma data precisa de dias inteiros. A mediana geral é 1 dia; os 40 fornecedores só de catálogo, sem recebimento, usam essa mediana e ficam marcados com `usou_mediana_geral`. |
| G4 | No `estoque_teste` (referência 31/10, última venda 30/09), o `fator_sazonal` marca o Círio como evento inativo, com 4 ocorrências e índice 0,498 para Temperos na ocorrência de 2026. No `estoque` (30/09) o Círio é ativo, com 3 ocorrências e 5 categorias confirmadas. | Com a referência em 31/10, o Círio de 11/10/2026 vira ocorrência elegível, mas a série só tem vendas até 30/09 e o resto é zero preenchido, o que derruba o índice da ocorrência. É artefato do catálogo de teste: a entrega simulada de 31/10 só trouxe cadastro de clientes. |
| G4 | **Pendente para a Etapa 7 (Integrante 3):** `saude_dados` ganha a checagem `vendas: dias sem venda no fim da série`, com `problemas = datediff(data_referencia, max(dia))` em `fato_vendas_diarias` e `status = atencao` acima de `DIAS_SEM_VENDA_TOLERADOS = 2`. Esperado: 0 e `ok` no `estoque`; 31 e `atencao` no `estoque_teste`. | A regra de elegibilidade das ocorrências supõe que há venda até `data_referencia`. Uma entrega com data de corte nova e sem vendas novas distorce em silêncio os fatores dos eventos mais recentes. Nos 1.369 dias de histórico (2023 a 30/09/2026) não há nenhum dia sem venda no PA, então a tolerância de 2 dias não gera falso alarme. O detalhe também está na Etapa 7 do plano da gold. |
| G4 | Backtest do fator sazonal (`notebooks/15_backtest_fator_sazonal`, `estoque`, 30/09): 55 casos de 7 eventos, previsão de 4 semanas com erro somado por semana. WAPE médio de 9,93% sem fator, 8,45% só nas categorias confirmadas, 7,88% em todas as categorias de evento ativo (regra da pipeline) e 8,37% em todos os eventos com 2 ocorrências. | O fator de evento ativo reduz o erro em cerca de 20% sobre não usar fator, e é a melhor das quatro variantes. A sondagem deu 12,2%, 10,1% e 7,5% com seis eventos; aqui entram sete, e três têm pouco efeito, o que reduz o erro sem fator. Comparar dia a dia daria cerca de 43% nos dois lados, por ruído diário, então o erro é medido por semana. Os números foram conferidos contra um cálculo independente em Python. |
| G5 | `risco_ruptura` tem três colunas além das do plano: `data_evento_horizonte`, `fator_pico_horizonte` e `data_corte_saldo`. `evento_no_horizonte` guarda o nome do evento, não o código. | O texto de `motivo_risco` precisa do nome, da data e do fator do evento; sem essas colunas, o motivo não teria como ser montado nem conferido. `data_corte_saldo` vem da entrega de onde o saldo de estoque realmente sai (`max(_extracao)` de `saldo_estoque`), e permite a expectation `referencia_igual_ao_corte`: no `estoque_teste` ela avisa, porque a entrega de 31/10 não trouxe saldo novo. |
| G5 | O motivo só cita o evento quando o fator de pico é de pelo menos 1,1 (`FATOR_MINIMO_NO_MOTIVO`), e só cita o atraso do fornecedor quando há compra aberta e a mediana é de pelo menos 1 dia. A cobertura aparece em dias inteiros, arredondada para baixo. Sem venda em 28 dias, o texto diz "sem venda nos últimos 28 dias". | Um evento com fator perto de 1 (ou abaixo) não explica risco e poluiria o texto. Arredondar a cobertura para baixo é o lado conservador. |
| G5 | O `fator_diario` passou a devolver também `data_central`, o dia do evento que originou o fator do dia. | Dá a data do evento para o motivo e para `dias_ate_evento` da Etapa 11. Só acrescenta uma coluna, o comportamento não muda. |
| G5 | No `estoque` (30/09), `risco_ruptura` tem 2.492 linhas: SEM GIRO 577, CRÍTICO 261, ALTO 453, MÉDIO 308 e BAIXO 893. 1.886 pares têm venda em 28 dias, 164 deles com disponível zero, todos CRÍTICO; 601 pares não têm regra de reposição. | Valores calculados direto das tabelas e conferidos por um cálculo independente em Python. Batem com o plano (1.886, 164 e 601). |
| G2 | `fato_vendas_diarias.valor_realizado` soma, linha a linha, subtotal × entregue ÷ pedida e dá R$ 298.069.723,19. Recalculado na silver com a mesma fórmula, dá R$ 298.069.716,61. | A diferença de R$ 6,58 (0,0000022%) é de arredondamento da divisão decimal. A coluna não entra em nenhum critério de aceite nem no cálculo do risco. |
| G6 | `sql/93_testes_invariantes_gold.sql` faz 118 verificações nas 16 tabelas da gold, mais 16 de idempotência: grain e chave nula, cobertura do schema, integridade com as dimensões, reconciliações com a silver, regras do risco e do fator sazonal, `data_referencia` única, LGPD. No `estoque` (30/09) todas passam. | Além do que o plano lista, o teste recalcula a classe de risco a partir dos números da própria linha, compara a variação diária do estoque com a soma das 7 colunas de movimento, confere a série sem lacunas até a referência e exige que as linhas do risco sejam produtos elegíveis vezes CDs ativos (623 × 4 = 2.492). Essas regras são as que o painel e o modelo supõem. |
| G6 | `sql/94_testes_snapshot_gold_2026-09-30.sql` guarda 75 números da entrega de 30/09, todos conferidos nas etapas 1 a 5. Fora dessa entrega, diz "não se aplica" e não confere nada. | Os valores de dinheiro e quantidade fracionada usam tolerância de 0,001. O `valor_realizado` (R$ 298.069.723,19) fica no snapshot do jeito que a gold calcula, sem corrigir a diferença de R$ 6,58 da G2. |
| G6 | `ops.impressao_gold` guarda contagem e soma de `xxhash64` das 16 tabelas a cada execução do `sql/93`. A idempotência só é comparada a partir da segunda execução com a mesma entrega e a mesma data de referência. | Os mesmos moldes de `ops.impressao_silver`. A tabela `previsao_*`, gravada fora da pipeline, não entra, porque depende do treino. |
| G11 | Compra aberta numa foto M = `qtd_pendente` da linha + soma das quantidades dos movimentos `compra_recebida` com `afeta_estoque` e `dia_movimento > M`. Linha `cancel` nunca conta, em nenhuma foto. | A foto precisa do que ainda não chegava em M: o pendente atual cobre o que segue em aberto e o movimento com dia posterior a M recupera o que chegou depois. Cancelamento é tratado como definitivo: a linha cancelada sai também das fotos anteriores ao cancelamento. Na foto atual, a soma por par bate com `fato_compras_abertas` (1.350 linhas, 358.318 un.) e a conferência por par contra `risco_ruptura` não dá nenhuma diferença em `demanda_base_dia` nem em `qtd_a_receber`. |
| G11 | `risco_ruptura_historico` não usa regra de reposição nem ponto de pedido do ERP: o ponto de pedido fica fora do histórico. | A regra de reposição não é versionada no tempo; o valor atual não valeria numa foto de 2023. O rótulo e o modelo da Etapa 13 usam só o que existe em toda foto. |
| G11 | A foto histórica usa o estoque físico (`estoque_final` da razão), não o disponível. | O rótulo `rompe_28d` mede o fim do estoque físico para vender; o disponível pode zerar por reserva sem falta real. |
| G11 | Números finais da foto histórica (`estoque`, 30/09): 318.464 linhas em 184 fotos (183 segundas + a atual), 309.390 com janela completa (179 fotos até 31/08/2026), taxa de ruptura 21,7%. `serie_demanda_semanal`: 195 semanas (02/01/2023 a 21/09/2026), 58 pares categoria × CD, 11.310 linhas. | O plano estimava ~307.595 elegíveis e 22,5% pela sondagem, que usava datas simplificadas; vale o número reconstruído da silver. Nem toda categoria vende nos 4 CDs (58 dos 60 pares), por isso 11.310 linhas e não 11.700. |
| G11 | O acerto da regra de risco (`sql/95_acerto_regra_risco.sql`, só fotos com janela completa): precisão 32–34%, recall 60–63% e alertas em 38–42% das fotos, estável nos 4 anos. | É a linha de base que o modelo da Etapa 13 precisa superar, com honestidade se não superar. O 95 roda por ano para acompanhar a regra a cada entrega. |
| G12 | A previsão de demanda não substitui o fator no risco: o melhor método é o próprio fator da gold aplicado à média das 4 semanas (WAPE 12,0% em 10 origens, contra 12,7% da média 4 semanas, 21,0% da semana do ano anterior e 12,2% do Holt-Winters nas 3 origens comuns). Nas semanas de evento, o fator dá 11,6% contra 17,2% do Holt-Winters. | O AutoML Forecasting não tem API de criação (só UI, serverless em Public Preview, sem garantia na Free Edition), então valeu o fallback do plano: Holt-Winters com statsmodels (sazonalidade de 52 semanas) nas 3 origens reservadas. A previsão vira `gold.previsao_demanda` (232 linhas, 4 semanas a partir de 28/09) com intervalo empírico p10–p90 da razão previsto/real do backtest, para painel e planejamento; o risco continua com o `fator_diario` da Etapa 5, porque nenhum método o superou. |
| G13 | O modelo de classificação supera a regra atual: HistGradientBoosting em 3 cortes temporais dá AUC-PR 0,51–0,56 (prevalência 0,20–0,25), precisão 39–44% com recall 65–72% no limiar, contra 26–30%/73–78% da regra ingênua de cobertura e 31–36%/62–65% da classe_risco; nos 100 primeiros por foto, 68–75%. | O limiar sai da validação (maior precisão com recall de ao menos 70%). A probabilidade complementa a classe_risco e não a substitui; cada linha traz os principais fatores por permutação (estoque e cobertura dominam). O MLflow registra os 6 runs no experimento projeto-erp-dti-risco e a foto atual (1.807 pares: 676 alta, 492 média, 639 baixa) vai para `gold.previsao_risco_ruptura`, retreinada até a última foto rotulada (31/08/2026). |
| G13 | O painel Risco de Ruptura ganhou as colunas “Prob. ruptura (28d)” e “Faixa prob.” na tabela Ranking e a métrica “Probabilidade alta (modelo)” no dataset, via LEFT JOIN com `previsao_risco_ruptura` por produto × CD. | 1.801 das 1.915 linhas do ranking têm probabilidade; as 114 sem previsão ficam em branco. A probabilidade aparece ao lado da classe, não no lugar dela. |
| G14 | As quatro tabelas novas seguem a convenção de tags: `contem_pii = nao` em todas; a série e a foto histórica nascem com `camada = gold` e `dominio = historico` na definição da pipeline, e as previsões recebem `camada = gold` e `dominio = demanda/risco` pelo `sql/11_tags_gold.sql`. | Materialized views de pipeline não aceitam `ALTER ... SET TBLPROPERTIES`: a tag delas entra na definição (`historico.py`) e vale a partir do refresh. O 11 roda só para as tabelas dos notebooks 20 e 21. |
| G14 | O 93 cobre as quatro tabelas novas no grain e nas checagens de integridade; as tabelas internas `event_log_*` da pipeline ficam isentas da checagem de completude, como as `__materialization_*`. | Sem a isenção, os event logs (não são tabelas de negócio) quebrariam o teste em qualquer execução. As previsões ficam fora da idempotência por serem gravadas por notebook, mas dentro do grain e do snapshot 94. |
| G15 | Fechamento da gold: 93 e 94 passam com as 4 tabelas novas (11.310 / 318.464 / 232 / 1.807 linhas), o dicionário delas está em `docs/DICIONARIO_GOLD.md`, o Genie ganhou as regras e exemplos das previsões, e o MLflow guarda os 6 runs e o modelo final. | Falta só o que não sai do repositório: acrescentar `previsao_risco_ruptura` e `previsao_demanda` às tabelas do espaço Genie na interface, e publicar o painel depois das mudanças no Ranking. |
| G16 | Busca automatizada no lugar da grade manual do notebook 21 (2026-11-29): 32 tentativas (HistGB ×24, RegLog ×3, RF ×2, ET ×2, features extras ×1) com seleção na validação temporal do corte_3, mais 5 features point-in-time de histórico de ruptura por produto×CD (`rupturas_91d`, `rupturas_182d`, `n_fotos_91d`, `dias_desde_ultima_ruptura`, `rompeu_foto_anterior`; a ruptura da foto t' só entra a partir de t'+28d). Vencedor: HistGB `learning_rate` 0,05, 31 folhas, 200 iterações, `min_samples_leaf` 40, L2 1,0. AUC-ROC médio 0,7976 nos 3 cortes (baseline 0,7913), AUC-PR 0,5586 (baseline ~0,537), precisão 40–44% e recall 65–74% no limiar. Notebook 21 em v2.0 com a métrica `aucroc_teste` nova. | O AutoML do Databricks (`databricks.automl`) exige cluster com Databricks Runtime ML; o workspace é serverless, então a busca automatizada rodou na sessão, com log no experimento projeto-erp-dti-risco (run `automl_hist_gb_v2_historico`). A meta pedida de AUC ≥ 0,85 não é alcançável com os dados atuais: a busca saturou em ~0,81 e o limite é estrutural do sinal disponível, não de ajuste — RF, ET e features extras não superaram o HistGB. |
| G16 | Investigação de dados diários: 17 features diárias point-in-time de `fato_estoque_diario` (janelas de 7/28/91 dias terminando na véspera da foto, via `UNIX_DATE` RANGE no Spark) ficaram fora do modelo. | No corte_3 o ganho foi marginal (AUC-ROC 0,8089 vs 0,8083; AUC-PR 0,5704 vs 0,5688): as agregações semanais do histórico já extraem o sinal disponível. `fato_compras_abertas` é um retrato do estado atual, sem histórico por foto, então as datas previstas por linha só servem para a foto atual — o que o histórico da Etapa 11 já cobre. |
| G16 | Deploy do modelo: wrapper pyfunc que serve `probabilidade_ruptura_28d` (não rótulo 0/1) validado em ambiente limpo (uv, dependências instaladas do zero) e registrado no Unity Catalog como `estoque.models.risco_ruptura` v1 (schema `estoque.models` criado para modelos). Endpoint de serving `risco_ruptura`: CPU Small, scale-to-zero habilitado; teste com linhas reais devolveu as mesmas probabilidades da validação em 0,2s. | O flavor sklearn puro serviria classe (0/1); o painel e o `previsao_risco_ruptura` usam probabilidade, então o wrapper mantém serving e treino coerentes. Scale-to-zero evita custo ocioso (primeira chamada após inatividade leva ~30–60s). URL de invocação: `https://dbc-d212a146-1aea.cloud.databricks.com/serving-endpoints/risco_ruptura/invocations`. |

Eventos locais confirmados pela Etapa 8 (analise_evento_regional)

Data da revisão: 21/11/2026. Revisado por: Alberto (Integrante 3) e Yago (Integrante 2).

Três eventos de abrangência cd saíram com status = efeito_confirmado:

Evento	CD	Categoria	Ocorrências	Índice 14d (min–max)	Decisão
aniversario_maraba	MAB	Doces e Chocolates	4	1,26 – 2,08	Mantido como efeito real
saire	STM	Castanhas e Sementes	4	1,19 – 1,54	Mantido como efeito real
expoama	MAB	Doces e Chocolates	4	1,44 – 1,80	Tratado como ruído estatístico
Por que expoama foi descartado
Só 4 ocorrências e volume de base baixo (15 a 38 un./dia), amostra pequena e sensível a variação aleatória.
Confirmou em uma única categoria (Doces e Chocolates), sem relação de negócio evidente com uma feira de agropecuária (expoama é a Expo Amazônia / feira agropecuária de Marabá).
Avaliação do grupo: o aumento de doces nessa janela é mais provável de ser coincidência de calendário (proximidade com outra data de consumo) do que efeito causal do evento.
Por que aniversario_maraba e saire foram mantidos
aniversario_maraba: aniversário de cidade com confraternização e venda de doces é uma hipótese de negócio plausível e consistente nos 4 anos (índice sempre > 1,25).
saire: festividade regional de Santarém ligada a produtos regionais (castanhas e sementes) é consistente com o perfil da categoria.
Impacto no dashboard (Etapa 9)
O status salvo na tabela analise_evento_regional não foi alterado (os três continuam efeito_confirmado, pois é o resultado literal da fórmula do plano).
No dashboard Calendário Regional, expoama é exibido com uma nota de cautela ("efeito estatístico não confirmado pela equipe: amostra pequena"), em vez de ser tratado com a mesma confiança que o Círio, aniversario_maraba e saire.
Responsáveis

Alberto (Integrante 3) — análise de eventos e dashboards. Yago (Integrante 2) — validação do negócio e da base de dados.

## Como usar o modelo de risco de ruptura (G16)

Modelo: `estoque.models.risco_ruptura` v1 no Unity Catalog (schema `estoque.models`), servido no endpoint `risco_ruptura` (CPU Small, scale-to-zero). Run de origem no experimento `projeto-erp-dti-risco`: `automl_hist_gb_v2_historico_serving`.

**Entrada.** 1 linha por produto × CD com as 35 features do notebook 21 (29 numéricas + 5 de histórico de ruptura + `categoria_id` e `cd_id`). Valores ausentes vão como `null` (o modelo imputa como no treino); `NaN` não é JSON válido e a chamada falha.

**Saída.** `{"predictions": [{"probabilidade_ruptura_28d": 0.1106}, ...]}` — probabilidade de o estoque físico zerar em até 28 dias a partir da foto.

**De dentro do Databricks (Python):**

```python
from mlflow.deployments import get_deploy_client

cliente = get_deploy_client("databricks")
registros = [
    {"mes": 11, "semana_ano": 48, "estoque_foto": 640.0, "cobertura_dias": 14.1, ...
     "categoria_id": "25", "cd_id": "1"},  # 35 colunas; ausentes como None
]
res = cliente.predict(endpoint="risco_ruptura", inputs={"dataframe_records": registros})
```

**De fora (REST):** `POST https://dbc-d212a146-1aea.cloud.databricks.com/serving-endpoints/risco_ruptura/invocations` com header `Authorization: Bearer <token>` (token pessoal do Databricks) e corpo `{"dataframe_records": [{...}]}` no mesmo formato.

**Faixas e limiar.** O endpoint devolve só a probabilidade. O limiar de alerta (maior precisão com recall de ao menos 70% na validação do último corte) e as faixas alta/média/baixa são aplicados pelo notebook 21 ao gravar `gold.previsao_risco_ruptura` (prob ≥ limiar: alta; ≥ metade do limiar: média; abaixo: baixa). Quem chama o endpoint aplica o próprio critério.

**Cold start.** Com scale-to-zero, a primeira chamada após inatividade leva ~30–60s; as seguintes respondem em décimos de segundo.

**Uso batch.** Para o uso principal (foto semanal), não é preciso chamar o endpoint: o notebook 21 grava `gold.previsao_risco_ruptura` e o painel Risco de Ruptura já mostra a probabilidade e a faixa no Ranking. O endpoint serve para consultas pontuais e integrações externas.