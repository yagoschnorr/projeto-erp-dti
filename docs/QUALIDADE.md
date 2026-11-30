# Qualidade dos dados da silver

Como a pipeline `projeto-erp-dti-medalhao` garante que a silver está correta, e o resultado da última execução: entrega de 30/09/2026, conferida no Databricks em 07/11/2026 (item 8.3 da proposta).

## Como a qualidade é garantida

| Camada de proteção | Onde fica | O que faz |
| --- | --- | --- |
| Contrato da bronze | `utilities/contratos_bronze.py` | Tipos fixos por tabela; coluna fora do contrato vai para `_rescued_data` e acende `schema_conforme`. |
| Expectations por tabela | decoradores `@dp.expect*` em cada tabela da silver | Regras linha a linha, com três severidades (abaixo). |
| Quarantine | `ops.quarentena_movimento_estoque` | Guarda, com o motivo, cada linha barrada por `expect_or_drop`. Nada some em silêncio. |
| Checagens entre tabelas | `transformations/qualidade/checagens_silver.py` → tabelas `ops.dq_*` | Reconciliações, unicidade e integridade referencial. Uma divergência para a pipeline. |
| Testes invariantes | `sql/91_testes_invariantes_silver.sql` | Valem para qualquer entrega: checagens `ops.dq_*`, chaves, cobertura de todas as tabelas e idempotência entre execuções. |
| Snapshot da entrega | `sql/92_testes_snapshot_2026-09-30.sql` | 59 números da entrega de 30/09; só roda quando ela é a vigente. |
| Testes unitários | `tests/unit/test_transformacoes.py` (notebook `10_testes_unitarios`) | Funções compartilhadas: entregas, deduplicação, fuso, textos, cidades, hash. |
| Prova de escalabilidade | `notebooks/90_simular_entrega_incremental` | Entrega incremental com clientes de outros estados, num catálogo separado. |

### Severidade das expectations

| Decorador | Quando | Efeito |
| --- | --- | --- |
| `expect_or_fail` | erro que corrompe o resultado (chave nula, classificação faltando, reconciliação quebrada, entrega sem manifesto) | a atualização da tabela para |
| `expect_or_drop` + quarantine | registro inválido que pode ser isolado | a linha sai da silver e vai para `ops.quarentena_*` com o motivo |
| `expect` | anomalia que não muda as métricas | a linha segue; a contagem aparece nas métricas da pipeline |

O Databricks conta cada expectation separadamente: uma linha que viola duas regras aparece nas duas contagens. Por isso `movimento_estoque` mostra 75 falhas em `quantidade_demandada_nao_negativa` (as 71 linhas de quantidade negativa também têm demanda negativa) e a quarantine tem 165 linhas, não 236.

## Achados do perfil e como cada um é tratado

Números da entrega de 30/09/2026. "Resultado" é o da última execução.

| Achado | Tratamento | Onde roda | Resultado |
| --- | --- | --- | --- |
| Cópias exatas em `stock_move`: 2.565 ids repetidos, idênticos coluna a coluna | `preparar` deduplica por id | todas as tabelas do ERP | 1.718.091 → 1.715.526 movimentos |
| `write_date` não existe em 9 tabelas | `deduplicar` desempata por extração, `write_date` quando existe e hash da linha | `utilities/transformacoes.py` | desempate determinístico; idempotência comprovada pelo 91 |
| Movimentos com quantidade negativa (71, todos com gêmeo positivo) | quarantine `quantidade_negativa` | `silver.movimento_estoque` | 71 em `ops.quarentena_movimento_estoque` |
| Movimentos sem produto (90, todos com gêmeo completo) | quarantine `produto_nulo` | `silver.movimento_estoque` | 90 na quarantine |
| Movimentos com quantidade demandada negativa (4, com quantidade 0 e gêmeo positivo) | quarantine `quantidade_demandada_negativa` | `silver.movimento_estoque` | 4 na quarantine; total 165, silver com 1.715.361 |
| Datas impossíveis em `stock_move.date` (1970 a 2206) | troca pela `write_date` e marca `data_corrigida`; movimento concluído fora do período para a pipeline | `silver.movimento_estoque` | 90 corrigidas; 0 fora do período |
| Estoque do razão = estoque do ERP | `ops.dq_reconciliacao_estoque` (`expect_or_fail`) | checagens | 2.089 pares produto × local, 0 divergências |
| Reservado = saídas de venda pendentes | `ops.dq_reservado` (`expect_or_fail`) | checagens | 1.948 pares, 0 divergências; reservado total 49.435 |
| O que vai chegar: em entradas pendentes `quantity` é 0 | `qtd_pendente` soma `quantidade_demandada` | `silver.item_compra` | 358.318 un. em 1.350 linhas |
| Saldo cancelado de compra | `qtd_saldo_cancelado` separado; nunca pedida − recebida | `silver.item_compra` | 606.771,5 un. |
| Compras atrasadas | atrasada = `dia_previsto < data_referencia` (calculada na gold) | gold (conferido no 92) | 307 linhas, 166 pedidos, 51 fornecedores, 63.144 un. |
| Recebido = soma dos recebimentos | `ops.dq_recebido` (`expect_or_fail`) | checagens | 145.997 linhas, 0 divergências |
| Entregue = entregas − devoluções (só mercadoria) | `ops.dq_entregue` (`expect_or_fail`) | checagens | 1.526.453 linhas, 0 divergências |
| Fuso: 6,3% dos pedidos mudam de dia na conversão | dia sempre no fuso do CD (Santarém em `America/Santarem`) | vendas, compras, estoque | 15.671 pedidos de venda com dia local ≠ dia UTC; 299.995 movimentos no fuso de Santarém |
| Quem é cliente | `customer_rank > 0` **ou** pedido de venda | `silver.parceiro` | 9.036 cadastros de cliente |
| Clientes duplicados (101 documentos com 2 cadastros) | golden record pelo documento | `silver.mapa_cliente`, `silver.cliente` | 8.935 clientes; 101 com 2 cadastros |
| Pedido de parceiro sem papel de cliente | `expect` `parceiro_com_papel_cliente` | `silver.pedido_venda` | 18 pedidos (esperado) |
| Fornecedores só no catálogo | fornecedor = rank > 0 ou em `product_supplierinfo` | `silver.fornecedor` | 102 fornecedores |
| Fornecedor principal | 1 por modelo, pela menor `sequence` | `ops.dq_fornecedor_principal` (`expect_or_fail`) | 665 modelos, 0 divergências |
| Documentos em 4 formatos | só dígitos; PF = 11, PJ = 14 | `silver.parceiro` | 9.555 documentos; `documento_com_tamanho_valido`: 0 falhas |
| E-mails com espaços e maiúsculas | normalização antes do hash | `silver.parceiro` | `email_com_formato_valido`: 0 falhas |
| Cidades com 177 grafias | reconhecimento pela lista do IBGE, por nome normalizado **e** UF | `silver.parceiro`, `ops.dq_cidades` | 9.738 de 9.738 reconhecidas, em 52 municípios; `ops.cidade_nao_reconhecida` vazia |
| Nomes de município repetidos entre UFs | nunca juntar só pelo nome | `reconhecer_municipio` | provado na Etapa 12: Capanema-PR ≠ Capanema-PA |
| Variante × modelo (581 ids diferentes) | junção só por `product_tmpl_id` | `silver.produto` | `ops.dq_integridade` sem órfãos |
| Códigos internos repetidos em produtos diferentes | `codigo_ambiguo` + `expect` `codigo_unico` | `silver.produto` | 4 variantes (2 códigos), esperado |
| Serviços | `eh_servico`; fora das checagens de entrega | `silver.produto`, `silver.item_venda` | 34.791 linhas de serviço em pedidos confirmados |
| Linhas de observação e seção nos pedidos | filtro de negócio `display_type IS NULL` (não é quarantine) | `silver.item_venda`, `silver.item_compra` | 1.565.341 → 1.562.865 linhas de venda |
| Bonificações | flag `eh_bonificacao` (conta na demanda) | `silver.item_venda` | 2.810 em pedidos confirmados |
| Venda confirmada sem `delivery_status` | `expect` `confirmada_com_status_entrega` | `silver.pedido_venda` | 456 pedidos (esperado) |
| Compra com chegada prevista antes do pedido | `expect` `prevista_depois_do_pedido` + flag | `silver.pedido_compra` | 162 pedidos (esperado) |
| Regras de reposição | 1 regra ativa por produto × CD | `ops.dq_regra_unica` (`expect_or_fail`) | 1.891 regras ativas, 0 duplicadas |
| Contas a pagar em rascunho | `eh_rascunho` fora de saldos e vencidos | `silver.titulo_pagar`, `silver.parcela_pagar` | rascunho R$ 350.858,90; em aberto R$ 9.145.914,46 em 3.898 parcelas; vencido R$ 234.448,82 em 172 |
| Saldo da parcela | `saldo_aberto` entre 0 e o valor (`expect_or_fail`) | `silver.parcela_pagar` | 0 falhas |
| Parcelas sem vencimento | `expect` `parcela_com_vencimento` | `silver.parcela_pagar` | 6 (esperado) |
| NF repetida | `expect` `nf_unica_por_fornecedor` + flag | `silver.titulo_pagar` | 218 faturas (esperado) |
| Pagamentos parciais | `eh_parcial` | `silver.pagamento` | flag pelo prefixo `P` da conciliação |
| Integridade referencial | 32 relações entre tabelas da silver | `ops.dq_integridade` (`expect_or_fail`) | 0 órfãos em todas |
| Chaves únicas | 29 tabelas | `ops.dq_unicidade` (`expect_or_fail`) | 29 de 29 sem chave repetida |
| Entrega sem manifesto | `ops.dq_extracao_com_manifesto` (`expect_or_fail`) | checagens | 0 |
| CD sem município e fuso configurados | `expect` em `silver.cd` e `ops.dq_cds_configurados` | checagens | 4 de 4 configurados |

## Avisos esperados na pipeline

Com a entrega de 30/09, só estas expectations `expect` registram falhas. Qualquer outro aviso é novidade e precisa ser investigado.

| Tabela | Expectation | Falhas |
| --- | --- | --- |
| `silver.produto` | `codigo_unico` | 4 |
| `silver.pedido_venda` | `confirmada_com_status_entrega` | 456 |
| `silver.pedido_venda` | `parceiro_com_papel_cliente` | 18 |
| `silver.pedido_compra` | `prevista_depois_do_pedido` | 162 |
| `silver.titulo_pagar` | `nf_unica_por_fornecedor` | 218 |
| `silver.parcela_pagar` | `parcela_com_vencimento` | 6 |

E estas `expect_or_drop` barram linhas para a quarantine:

| Tabela | Expectation | Linhas |
| --- | --- | --- |
| `silver.movimento_estoque` | `quantidade_nao_negativa` | 71 |
| `silver.movimento_estoque` | `produto_presente` | 90 |
| `silver.movimento_estoque` | `quantidade_demandada_nao_negativa` | 75 (71 já contadas acima) |

## Checagens entre tabelas (`ops.dq_*`)

| Tabela | Regra | Severidade | Checados | Divergentes |
| --- | --- | --- | --- | --- |
| `dq_extracao_com_manifesto` | toda extração da bronze tem manifesto | para | 1 | 0 |
| `dq_reconciliacao_estoque` | soma do razão = estoque físico, por produto × local (tolerância 0,001) | para | 2.089 | 0 |
| `dq_reservado` | reservado = saídas de venda pendentes, por produto × local | para | 1.948 | 0 |
| `dq_recebido` | recebido de cada item de compra = recebimentos concluídos | para | 145.997 | 0 |
| `dq_entregue` | entregue de cada item de mercadoria = entregas − devoluções | para | 1.526.453 | 0 |
| `dq_unicidade` | linhas = chaves distintas, e tabela não vazia | para | 29 tabelas | 0 |
| `dq_integridade` | chave estrangeira preenchida tem destino | para | 32 relações | 0 órfãos |
| `dq_fornecedor_principal` | exatamente 1 fornecedor principal por modelo | para | 665 | 0 |
| `dq_regra_unica` | no máximo 1 regra ativa por produto × CD | para | 1.891 | 0 |
| `dq_cidades` | até 1% dos parceiros com cidade não reconhecida | registra | 9.738 | 0 (0,00%) |
| `dq_cds_configurados` | todo CD ativo tem município e fuso configurados | registra | 4 | 0 |

## Testes SQL e prova de escalabilidade

| Teste | Último resultado |
| --- | --- |
| `sql/90_testes_aceite.sql` (bronze) | 21 de 21 tabelas (Etapa 1) |
| `sql/91_testes_invariantes_silver.sql` no `estoque` | 98 verificações com 0 problemas; idempotência comparada com a execução anterior: 29 tabelas idênticas linha a linha |
| `sql/92_testes_snapshot_2026-09-30.sql` no `estoque` | 59 de 59 |
| 91 e 92 no `estoque_teste`, reconstruído do zero com outro salt | 98 com 0 problemas; 59 de 59 |
| `notebooks/90_simular_entrega_incremental` | 15 de 15: só as 5 linhas novas lidas; Teresina-PI, Capanema-PR e Macapá-AP reconhecidas; "Cidade Inventada" em `ops.cidade_nao_reconhecida`; 25 tabelas sem mudança |
| 91 e 92 no `estoque_teste` depois da entrega incremental | 98 com 0 problemas; snapshot "não se aplica" |

## Qualidade da gold (Etapas 11 a 15)

| Camada de proteção | Onde fica | Último resultado (entrega de 30/09) |
| --- | --- | --- |
| `sql/93_testes_invariantes_gold.sql` | grain de 23 tabelas (chave única e não nula), integridade referencial, reconciliações com a silver, regras de risco, corte de `data_referencia` e checagens LGPD; idempotência por impressão em `ops.impressao_gold` | 0 problemas; as duas tabelas de previsão entram no grain e nas checagens, mas ficam fora da idempotência porque são gravadas por notebook, não pela pipeline |
| `sql/94_testes_snapshot_gold_2026-09-30.sql` | números da entrega de 30/09 | 0 divergências, incluindo as 4 tabelas novas: `serie_demanda_semanal` 11.310, `risco_ruptura_historico` 318.464, `previsao_demanda` 232 e `previsao_risco_ruptura` 1.807 linhas |
| CHECK dos notebooks 20 e 21 | contagem impressa ao gravar cada tabela de previsão | 232 pares categoria × CD nas 4 semanas seguintes; 1.807 pares produto × CD (676 alta, 492 média, 639 baixa) |
| `sql/95_acerto_regra_risco.sql` | acerto da `classe_risco` nas fotos com janela completa, por ano | precisão 32–34%, recall 60–63%, estável nos 4 anos |
| `tests/unit/test_regras_gold.py` | regras do histórico e testes de vazamento de dados | todos passando |

A série semanal e a foto histórica são materialized views da pipeline, com as tags `camada`, `dominio` e `contem_pii` na própria definição (`transformations/gold/historico.py`). As tabelas de previsão são tabelas comuns dos notebooks 20 e 21 e recebem as mesmas tags pelo `sql/11_tags_gold.sql`.

## O que fazer quando algo falha

1. **Expectation `expect_or_fail` ou checagem `ops.dq_*`:** a pipeline para na tabela. Abra a tabela `ops.dq_*` (ou a expectation no grafo) para ver quantas linhas divergem e investigue a causa na bronze. Não afrouxe a regra para passar: se a regra estiver errada, registre a decisão em `docs/DECISOES.md`.
2. **Linhas novas na quarantine:** consulte `ops.quarentena_movimento_estoque` por `motivo` e `_extracao`. Se o registro tiver correção, ela vem numa nova entrega.
3. **Cidade não reconhecida:** veja `ops.cidade_nao_reconhecida`. Se for grafia de um município real, acrescente o apelido em `APELIDOS_CIDADE` (`utilities/referencias.py`).
4. **CD novo:** acrescente a sigla, o município e o fuso em `CDS` (`utilities/referencias.py`).
5. **Teste 91 com idempotência divergente:** duas execuções sobre as mesmas entregas geraram tabelas diferentes. Compare a tabela indicada entre as duas execuções em `ops.impressao_silver` e procure o desempate não determinístico.
