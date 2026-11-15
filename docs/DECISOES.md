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
| G2 | `fato_vendas_diarias.valor_realizado` soma, linha a linha, subtotal × entregue ÷ pedida e dá R$ 298.069.723,19. Recalculado na silver com a mesma fórmula, dá R$ 298.069.716,61. | A diferença de R$ 6,58 (0,0000022%) é de arredondamento da divisão decimal. A coluna não entra em nenhum critério de aceite nem no cálculo do risco. |
