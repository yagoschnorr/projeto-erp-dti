# Dicionário da silver

Tabelas do schema `silver` (e as de controle em `ops` que a silver alimenta), geradas pela pipeline `projeto-erp-dti-medalhao`. Tipos e regras conferidos contra o código e contra a entrega de 30/09/2026; o número de linhas é o dessa entrega.

Convenções:

- Nomes em português, `snake_case`. `_id` é chave; `_utc` é o horário original do ERP (`TIMESTAMP_NTZ` em UTC); `_local` é o mesmo horário no fuso do CD do fato; `dia_` é a data local.
- Tipos: chaves `bigint`; quantidades `decimal(18,3)`; valores em reais `decimal(18,2)`; preços unitários e custos `decimal(18,4)`; percentuais `decimal(9,4)`.
- As chaves são os ids do Odoo (natural keys); o município é o código IBGE.
- Toda tabela vinda do ERP termina com `_extracao` e `_arquivo_origem`: qualquer linha é rastreável até a entrega e o arquivo.
- Uma tabela só lê a versão mais recente de cada `id` desde a última entrega completa (`preparar`); `saldo_estoque` lê só a entrega mais recente.
- Dados pessoais: ver `docs/LGPD.md`. `contem_pii = pseudonimizada` marca as tabelas com hash ou pseudônimo.
- Expectations: **para** = `expect_or_fail`, **quarantine** = `expect_or_drop` com a linha em `ops.quarentena_*`, **registra** = `expect` (a linha segue). Regras entre tabelas: `docs/QUALIDADE.md`.

## Índice

| Tabela | Grain | Linhas (30/09) | PII |
| --- | --- | --- | --- |
| [`silver.extracao`](#silverextracao) | 1 linha por pasta extracao=AAAA-MM-DD, lida do manifesto.json | 1 | não |
| [`silver.parametros_execucao`](#silverparametros_execucao) | 1 linha: data de referência (o 'hoje' das métricas) e extrações em uso | 1 | não |
| [`silver.municipio`](#silvermunicipio) | 1 linha por município | 5.571 | não |
| [`silver.uf`](#silveruf) | 1 linha por UF | 27 | não |
| [`silver.unidade_medida`](#silverunidade_medida) | 1 linha por unidade | 6 | não |
| [`silver.categoria`](#silvercategoria) | 1 linha por categoria | 18 | não |
| [`silver.cd`](#silvercd) | 1 linha por CD | 4 | não |
| [`silver.local_estoque`](#silverlocal_estoque) | 1 linha por local | 15 | não |
| [`silver.tipo_operacao`](#silvertipo_operacao) | 1 linha por tipo | 12 | não |
| [`silver.condicao_pagamento`](#silvercondicao_pagamento) | 1 linha por condição | 9 | não |
| [`silver.produto`](#silverproduto) | 1 linha por variante | 678 | não |
| [`silver.fornecedor_produto`](#silverfornecedor_produto) | 1 linha por fornecedor x modelo (product_supplierinfo) | 819 | não |
| [`silver.parceiro`](#silverparceiro) | 1 linha por parceiro | 9.767 | pseudonimizada |
| [`silver.mapa_cliente`](#silvermapa_cliente) | 1 linha por cadastro de cliente | 9.036 | pseudonimizada |
| [`silver.cliente`](#silvercliente) | 1 linha por cliente | 8.935 | pseudonimizada |
| [`silver.fornecedor`](#silverfornecedor) | 1 linha por fornecedor | 102 | pseudonimizada |
| [`silver.usuario`](#silverusuario) | 1 linha por usuário | 29 | pseudonimizada |
| [`silver.movimento_estoque`](#silvermovimento_estoque) | 1 linha por movimento | 1.715.361 | não |
| [`silver.razao_estoque`](#silverrazao_estoque) | 1 linha por movimento concluído e CD afetado, com quantidade positiva na entrada e negativa na saída | 1.623.725 | não |
| [`silver.saldo_estoque`](#silversaldo_estoque) | 1 linha por produto x local | 1.919 | não |
| [`silver.regra_reposicao`](#silverregra_reposicao) | 1 linha por regra | 2.011 | não |
| [`silver.pedido_venda`](#silverpedido_venda) | 1 linha por pedido | 248.073 | não |
| [`silver.item_venda`](#silveritem_venda) | 1 linha por linha de produto | 1.562.865 | não |
| [`silver.pedido_compra`](#silverpedido_compra) | 1 linha por pedido | 54.246 | não |
| [`silver.item_compra`](#silveritem_compra) | 1 linha por linha de produto do pedido | 145.997 | não |
| [`silver.recebimento_compra`](#silverrecebimento_compra) | 1 linha por movimento compra_recebida concluído | 144.353 | não |
| [`silver.titulo_pagar`](#silvertitulo_pagar) | 1 linha por fatura | 93.039 | não |
| [`silver.parcela_pagar`](#silverparcela_pagar) | 1 linha por parcela | 133.386 | não |
| [`silver.pagamento`](#silverpagamento) | 1 linha por baixa | 134.383 | não |
| [`ops.quarentena_movimento_estoque`](#opsquarentena_movimento_estoque) | 1 linha por movimento barrado | 165 | não |
| [`ops.cidade_nao_reconhecida`](#opscidade_nao_reconhecida) | 1 linha por grafia e UF | 0 | não |

## Controle

### `silver.extracao`

Entregas do ERP recebidas. 1 linha por pasta extracao=AAAA-MM-DD, lida do manifesto.json.

- **Origem:** `bronze.manifesto_extracao`.
- **Linhas na entrega de 30/09:** 1.
- **Propriedades:** `camada = silver`, `dominio = controle`, `contem_pii = nao`.
- **Expectations:** `tipo_valido` (para a pipeline): `tipo IN ('completa', 'incremental')`; `data_corte_igual_a_pasta` (para a pipeline): `data_corte = to_date(_extracao)`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `_extracao` | `string` | Nome da entrega (data da pasta `extracao=AAAA-MM-DD`). Chave. |
| `data_corte` | `date` | Data de corte declarada no manifesto. Precisa ser igual à data da pasta. |
| `tipo` | `string` | `completa` ou `incremental` (minúsculas). |
| `observacao` | `string` | Texto livre do manifesto. |
| `_arquivo_origem` | `string` | Caminho do `manifesto.json`. |

### `silver.parametros_execucao`

Parâmetros desta execução, 1 linha: data de referência (o 'hoje' das métricas) e extrações em uso.

- **Origem:** `silver.extracao` + parâmetro `projeto_erp.data_referencia`.
- **Linhas na entrega de 30/09:** 1.
- **Propriedades:** `camada = silver`, `dominio = controle`, `contem_pii = nao`.
- **Expectations:** `ha_entrega_completa` (para a pipeline): `extracao_base IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `data_referencia` | `date` | O "hoje" das métricas: data de corte da entrega mais recente (`auto`) ou a data fixada no parâmetro. |
| `referencia_automatica` | `boolean` | `true` quando o parâmetro é `auto`. |
| `extracao_mais_recente` | `string` | Entrega mais recente recebida. Limite superior das datas de movimento concluído. |
| `extracao_base` | `string` | Última entrega `completa`. A silver lê esta e as posteriores. |

## Referência e cadastros

### `silver.municipio`

Municípios brasileiros da lista oficial do IBGE (versão mais recente). 1 linha por município.

- **Origem:** `bronze.ibge_municipio` (versão mais recente da lista do IBGE).
- **Linhas na entrega de 30/09:** 5.571.
- **Propriedades:** `camada = silver`, `dominio = referencia`, `contem_pii = nao`.
- **Expectations:** `uf_presente` (para a pipeline): `uf IS NOT NULL`; `codigo_ibge_com_7_digitos` (para a pipeline): `municipio_id BETWEEN 1000000 AND 9999999`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `municipio_id` | `bigint` | Código IBGE (7 dígitos). Chave. |
| `nome` | `string` | Nome oficial do município. |
| `uf` | `string` | Sigla da UF (pelo caminho microrregião ou região imediata). |
| `uf_nome` | `string` | Nome da UF. |
| `regiao` | `string` | Região do IBGE. |
| `chave` | `string` | Nome normalizado (minúsculas, sem acento nem pontuação), usado para reconhecer cidades. |
| `versao_ibge` | `string` | Versão da lista do IBGE (data do download). |

### `silver.uf`

Estados brasileiros do ERP. 1 linha por UF.

- **Origem:** `bronze.res_country_state`.
- **Linhas na entrega de 30/09:** 27.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = nao`.
- **Expectations:** `sigla_presente` (para a pipeline): `sigla IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `uf_id` | `bigint` | Id do estado no ERP (`res_country_state.id`). Chave. |
| `sigla` | `string` | Sigla da UF (`code`). É ela que liga ao IBGE. |
| `nome` | `string` | Nome da UF. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.unidade_medida`

Unidades de medida. 1 linha por unidade.

- **Origem:** `bronze.uom_uom`.
- **Linhas na entrega de 30/09:** 6.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = nao`.
- **Expectations:** `nome_presente` (para a pipeline): `nome IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `unidade_id` | `bigint` | Id da unidade. Chave. |
| `nome` | `string` | Nome no ERP (texto traduzível vira o valor `pt_BR`). |
| `fator_relativo` | `decimal(18,6)` | Fator em relação à unidade de referência da categoria (`relative_factor`). |
| `arredondamento` | `decimal(18,6)` | Precisão de arredondamento (`rounding`). |
| `ativo` | `boolean` | Registro ativo no ERP (`active`). O Odoo arquiva em vez de apagar. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.categoria`

Categorias de produto, com a seção (2º nível do caminho). 1 linha por categoria.

- **Origem:** `bronze.product_category`.
- **Linhas na entrega de 30/09:** 18.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = nao`.
- **Expectations:** `nome_presente` (para a pipeline): `nome IS NOT NULL`; `secao_presente` (para a pipeline): `secao IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `categoria_id` | `bigint` | Id da categoria. Chave. |
| `nome` | `string` | Nome no ERP (texto traduzível vira o valor `pt_BR`). |
| `caminho` | `string` | Caminho completo na árvore de categorias (`complete_name`). |
| `categoria_pai_id` | `bigint` | Categoria pai. |
| `nivel` | `int` | Profundidade na árvore (pelo `parent_path`). |
| `secao` | `string` | 2º nível do caminho (a seção da loja); o caminho inteiro quando a categoria está no 1º nível. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.cd`

Centros de distribuição, com município e fuso de operação. 1 linha por CD.

- **Origem:** `bronze.stock_warehouse` + `utilities/referencias.py` (`CDS`) + `silver.municipio`.
- **Linhas na entrega de 30/09:** 4.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = nao`.
- **Expectations:** `cd_configurado` (só registra): `cd_configurado`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `cd_id` | `bigint` | CD (`stock_warehouse.id`). Chave para `silver.cd`. |
| `sigla` | `string` | Sigla do CD (`code`): BEL, CAS, MAB, STM. Liga à configuração de `utilities/referencias.py`. |
| `nome` | `string` | Nome no ERP (texto traduzível vira o valor `pt_BR`). |
| `local_estoque_id` | `bigint` | Local de estoque principal do CD (`lot_stock_id`). |
| `municipio_id` | `bigint` | Município do CD, de `utilities/referencias.py` (o ERP não guarda o endereço do CD). |
| `cidade` | `string` | Nome do município do CD no IBGE. |
| `uf` | `string` | UF do CD. |
| `fuso` | `string` | Fuso em que o CD opera (`America/Belem` ou `America/Santarem`). |
| `cd_configurado` | `boolean` | `false` quando o CD não está em `CDS`: usa o fuso padrão e acende a expectation `cd_configurado`. |
| `ativo` | `boolean` | Registro ativo no ERP (`active`). O Odoo arquiva em vez de apagar. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.local_estoque`

Locais de estoque. O uso define a natureza: internal é estoque físico de um CD. 1 linha por local.

- **Origem:** `bronze.stock_location`.
- **Linhas na entrega de 30/09:** 15.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = nao`.
- **Expectations:** `cd_do_local_interno` (para a pipeline): `uso <> 'internal' OR cd_id IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `local_id` | `bigint` | Local de estoque. Chave para `silver.local_estoque`. |
| `nome` | `string` | Nome no ERP (texto traduzível vira o valor `pt_BR`). |
| `nome_completo` | `string` | Caminho completo do local (`complete_name`). |
| `uso` | `string` | Natureza do local (`usage`): `internal` (estoque físico de um CD), `supplier`, `customer`, `inventory`, `transit`, `view`. |
| `local_pai_id` | `bigint` | Local pai. |
| `cd_id` | `bigint` | CD dono do local. Obrigatório para locais `internal`. |
| `eh_sucata` | `boolean` | Local de perda (`usage = 'inventory'` e nome `Sucata`). |
| `ativo` | `boolean` | Registro ativo no ERP (`active`). O Odoo arquiva em vez de apagar. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.tipo_operacao`

Tipos de operação de estoque (recebimento, entrega, transferência) de cada CD. 1 linha por tipo.

- **Origem:** `bronze.stock_picking_type`.
- **Linhas na entrega de 30/09:** 12.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = nao`.
- **Expectations:** `codigo_conhecido` (só registra): `codigo IN ('incoming', 'outgoing', 'internal')`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `tipo_operacao_id` | `bigint` | Tipo de operação de estoque. Chave para `silver.tipo_operacao`. |
| `nome` | `string` | Nome no ERP (texto traduzível vira o valor `pt_BR`). |
| `codigo` | `string` | `incoming` (recebimento), `outgoing` (entrega) ou `internal`. |
| `cd_id` | `bigint` | CD do tipo de operação. |
| `local_origem_padrao_id` | `bigint` | Local de origem padrão. |
| `local_destino_padrao_id` | `bigint` | Local de destino padrão. |
| `ativo` | `boolean` | Registro ativo no ERP (`active`). O Odoo arquiva em vez de apagar. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.condicao_pagamento`

Condições de pagamento a fornecedores. 1 linha por condição.

- **Origem:** `bronze.account_payment_term`.
- **Linhas na entrega de 30/09:** 9.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = nao`.
- **Expectations:** `nome_presente` (para a pipeline): `nome IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `condicao_pagamento_id` | `bigint` | Condição de pagamento. Chave para `silver.condicao_pagamento`. |
| `nome` | `string` | Nome no ERP (texto traduzível vira o valor `pt_BR`). |
| `descricao` | `string` | Texto da condição (`note`, em `pt_BR` quando traduzível). |
| `ativo` | `boolean` | Registro ativo no ERP (`active`). O Odoo arquiva em vez de apagar. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.produto`

Produtos (variantes) com modelo, categoria, unidade, preço e custo. 1 linha por variante.

- **Origem:** `bronze.product_product` + `bronze.product_template` + `silver.categoria` + `silver.unidade_medida`.
- **Linhas na entrega de 30/09:** 678.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = nao`.
- **Expectations:** `nome_presente` (para a pipeline): `nome IS NOT NULL`; `categoria_presente` (para a pipeline): `categoria_id IS NOT NULL`; `modelo_presente` (para a pipeline): `modelo_id IS NOT NULL`; `codigo_unico` (só registra): `NOT codigo_ambiguo`; `tipo_conhecido` (só registra): `tipo IN ('mercadoria', 'servico')`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `produto_id` | `bigint` | Variante do produto (`product_product.id`). Chave para `silver.produto`. |
| `modelo_id` | `bigint` | Modelo do produto (`product_tmpl_id`). Junções com fornecedor e preço são sempre por ele, nunca pelo `id` da variante. |
| `codigo` | `string` | Código interno (`default_code`). |
| `codigo_barras` | `string` | Código de barras. |
| `nome` | `string` | Nome do modelo (`pt_BR`). |
| `categoria_id` | `bigint` | Categoria. Chave para `silver.categoria`. |
| `categoria` | `string` | Nome da categoria. |
| `secao` | `string` | Seção da categoria. |
| `tipo` | `string` | `mercadoria` (`consu`) ou `servico` (`service`). |
| `eh_servico` | `boolean` | Produto do tipo serviço (não gera movimento de estoque). |
| `controla_estoque` | `boolean` | Produto estocável (`is_storable`). |
| `unidade_id` | `bigint` | Unidade de medida. |
| `unidade` | `string` | Nome da unidade. |
| `marca` | `string` | Marca (`x_studio_marca`). |
| `validade_dias` | `int` | Validade em dias (`x_studio_validade_dias`). |
| `preco_venda` | `decimal(18,2)` | Preço de tabela (`list_price`), em R$. |
| `custo` | `decimal(18,4)` | Custo padrão da empresa `projeto_erp.empresa_id` (`standard_price`), em R$. |
| `pode_vender` | `boolean` | Disponível para venda (`sale_ok`). |
| `pode_comprar` | `boolean` | Disponível para compra (`purchase_ok`). |
| `variante_ativa` | `boolean` | Variante ativa. |
| `modelo_ativo` | `boolean` | Modelo ativo. |
| `ativo` | `boolean` | Variante **e** modelo ativos. |
| `codigo_ambiguo` | `boolean` | O mesmo `codigo` está em mais de um modelo ativo (2 códigos na entrega de 30/09). Não use o código como chave. |
| `criado_em_utc` | `timestamp_ntz` | Criação do registro no ERP (`create_date`), em UTC. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.fornecedor_produto`

Fornecedores de cada modelo de produto, com preço, lote mínimo e prazo. 1 linha por fornecedor x modelo (product_supplierinfo).

- **Origem:** `bronze.product_supplierinfo`.
- **Linhas na entrega de 30/09:** 819.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = nao`.
- **Expectations:** `fornecedor_presente` (para a pipeline): `fornecedor_id IS NOT NULL`; `modelo_presente` (para a pipeline): `modelo_id IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `fornecedor_produto_id` | `bigint` | Id da linha de `product_supplierinfo`. Chave. |
| `fornecedor_id` | `bigint` | Fornecedor (`res_partner.id`). Chave para `silver.fornecedor`. |
| `modelo_id` | `bigint` | Modelo de produto fornecido. |
| `codigo_no_fornecedor` | `string` | Código do produto no fornecedor. |
| `preco_compra` | `decimal(18,4)` | Preço de compra combinado, em R$. |
| `lote_minimo` | `decimal(18,3)` | Quantidade mínima de compra. |
| `prazo_entrega_dias` | `int` | Prazo de entrega prometido, em dias (`delay`). |
| `sequencia` | `int` | Prioridade do fornecedor no ERP (`sequence`; menor = preferido). |
| `eh_principal` | `boolean` | Fornecedor principal do modelo: menor `sequencia` (nulos por último), desempate pelo id. Exatamente 1 por modelo. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

## Parceiros

### `silver.parceiro`

Parceiros do ERP (clientes, fornecedores, contatos e usuários) com dados pessoais pseudonimizados. 1 linha por parceiro.

- **Origem:** `bronze.res_partner` + `res_users`, `product_supplierinfo` e `sale_order` (papéis) + `silver.uf` + `silver.municipio` + salt de `ops.config_seguranca`.
- **Linhas na entrega de 30/09:** 9.767.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = pseudonimizada`.
- **Expectations:** `cidade_reconhecida_no_ibge` (só registra): `cidade_informada IS NULL OR cidade_reconhecida`; `email_com_formato_valido` (só registra): `email_hash IS NULL OR email_valido`; `documento_com_tamanho_valido` (só registra): `NOT tem_documento OR tipo_pessoa IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `parceiro_id` | `bigint` | Id do parceiro (`res_partner.id`). Chave. |
| `parceiro_pai_id` | `bigint` | Empresa à qual o contato pertence (`parent_id`). |
| `eh_empresa` | `boolean` | Cadastro de empresa (`is_company`). |
| `eh_cliente_erp` | `boolean` | Tem papel de cliente no ERP (`customer_rank > 0`). |
| `tem_pedido_venda` | `boolean` | Aparece como parceiro em algum pedido de venda. |
| `eh_cliente` | `boolean` | Cliente = papel de cliente **ou** pedido de venda. |
| `eh_fornecedor` | `boolean` | Fornecedor = papel de fornecedor (`supplier_rank > 0`) **ou** presença no catálogo de fornecedores do produto. |
| `tem_compra` | `boolean` | Tem papel de fornecedor no ERP (`supplier_rank > 0`). |
| `eh_contato` | `boolean` | Contato de uma empresa (`parent_id` preenchido). |
| `eh_usuario` | `boolean` | Parceiro de um usuário do ERP. |
| `tipo_pessoa` | `string` | `PF` (11 dígitos), `PJ` (14 dígitos) ou nulo (sem documento ou tamanho inválido). |
| `tem_documento` | `boolean` | Tem CPF/CNPJ preenchido. |
| `documento_hash` | `string` | SHA-256 do CPF/CNPJ (só dígitos) com salt. Chave para cruzar cadastros sem expor o documento. |
| `documento_mascarado` | `string` | CPF/CNPJ com todos os dígitos trocados por `*`, menos os 2 últimos. |
| `nome_exibicao` | `string` | Nome que pode ser mostrado: razão social de empresa; pseudônimo `Usuário <id>`, `Contato <id>`, `Cliente PF <id>` ou `Pessoa <id>` para pessoa física. |
| `email_hash` | `string` | SHA-256 do e-mail normalizado (minúsculas, sem espaços) com salt. |
| `email_valido` | `boolean` | E-mail normalizado com formato válido. |
| `telefone_hash` | `string` | SHA-256 do telefone (só dígitos) com salt. |
| `cidade_informada` | `string` | Cidade como digitada no ERP, com iniciais maiúsculas. |
| `municipio_id` | `bigint` | Código IBGE reconhecido por nome normalizado **e** UF. Nulo se não reconhecido. |
| `cidade` | `string` | Nome oficial do município no IBGE; se não reconhecido, a cidade digitada com iniciais maiúsculas. |
| `uf` | `string` | Sigla da UF. |
| `regiao` | `string` | Região do IBGE (Norte, Nordeste...). Nula se o município não foi reconhecido. |
| `cidade_reconhecida` | `boolean` | A cidade casou com a lista do IBGE. |
| `segmento` | `string` | Segmento comercial (`x_studio_segmento`). |
| `codigo_interno` | `string` | Código interno do parceiro (`ref`). |
| `vendedor_id` | `bigint` | Vendedor responsável (`user_id`). Chave para `silver.usuario`. |
| `ativo` | `boolean` | Registro ativo no ERP (`active`). O Odoo arquiva em vez de apagar. |
| `criado_em_utc` | `timestamp_ntz` | Criação do registro no ERP (`create_date`), em UTC. |
| `atualizado_em_utc` | `timestamp_ntz` | Última alteração no ERP (`write_date`), em UTC. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.mapa_cliente`

Liga cada cadastro de cliente ao cliente consolidado: o cadastro mais antigo do mesmo documento. 1 linha por cadastro de cliente.

- **Origem:** `silver.parceiro` (parceiros com `eh_cliente`).
- **Linhas na entrega de 30/09:** 9.036.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = pseudonimizada`.
- **Expectations:** `cliente_consolidado_presente` (para a pipeline): `cliente_id IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `parceiro_id` | `bigint` | Cadastro de cliente (`res_partner.id`). Chave. |
| `cliente_id` | `bigint` | Cliente consolidado: o cadastro mais antigo com o mesmo documento (sem documento, o próprio cadastro). |

### `silver.cliente`

Clientes consolidados (golden record por documento). 1 linha por cliente.

- **Origem:** `silver.parceiro` + `silver.mapa_cliente`.
- **Linhas na entrega de 30/09:** 8.935.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = pseudonimizada`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `cliente_id` | `bigint` | Id do cadastro principal (o mais antigo do documento). Chave. |
| `tipo_pessoa` | `string` | `PF` (11 dígitos), `PJ` (14 dígitos) ou nulo (sem documento ou tamanho inválido). |
| `documento_hash` | `string` | SHA-256 do CPF/CNPJ (só dígitos) com salt. Chave para cruzar cadastros sem expor o documento. |
| `documento_mascarado` | `string` | CPF/CNPJ com todos os dígitos trocados por `*`, menos os 2 últimos. |
| `nome_exibicao` | `string` | Razão social (PJ) ou pseudônimo `Cliente PF <id>` (PF). |
| `segmento` | `string` | Segmento do cadastro principal. |
| `municipio_id` | `bigint` | Código IBGE do município (7 dígitos). Chave para `silver.municipio`. |
| `cidade` | `string` | Nome oficial do município no IBGE; se não reconhecido, a cidade digitada com iniciais maiúsculas. |
| `uf` | `string` | Sigla da UF. |
| `regiao` | `string` | Região do IBGE (Norte, Nordeste...). Nula se o município não foi reconhecido. |
| `vendedor_id` | `bigint` | Vendedor do cadastro principal. |
| `criado_em_utc` | `timestamp_ntz` | Criação do cadastro principal, em UTC. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |
| `qtd_cadastros` | `bigint` | Quantos cadastros do ERP foram consolidados neste cliente. |
| `tem_papel_cliente_erp` | `boolean` | Algum cadastro consolidado tem `customer_rank > 0`. |
| `ativo` | `boolean` | Algum cadastro consolidado está ativo. |

### `silver.fornecedor`

Fornecedores: parceiros com compra ou presentes no catálogo de fornecedores do produto. 1 linha por fornecedor.

- **Origem:** `silver.parceiro` (parceiros com `eh_fornecedor`).
- **Linhas na entrega de 30/09:** 102.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = pseudonimizada`.
- **Expectations:** `fornecedor_eh_empresa` (só registra): `eh_empresa`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `fornecedor_id` | `bigint` | Fornecedor (`res_partner.id`). Chave para `silver.fornecedor`. |
| `nome` | `string` | Razão social (ou pseudônimo, se pessoa física). |
| `eh_empresa` | `boolean` | Cadastro de empresa. Esperado sempre `true` (expectation `fornecedor_eh_empresa`). |
| `documento_hash` | `string` | SHA-256 do CPF/CNPJ (só dígitos) com salt. Chave para cruzar cadastros sem expor o documento. |
| `documento_mascarado` | `string` | CPF/CNPJ com todos os dígitos trocados por `*`, menos os 2 últimos. |
| `municipio_id` | `bigint` | Código IBGE do município (7 dígitos). Chave para `silver.municipio`. |
| `cidade` | `string` | Nome oficial do município no IBGE; se não reconhecido, a cidade digitada com iniciais maiúsculas. |
| `uf` | `string` | Sigla da UF. |
| `regiao` | `string` | Região do IBGE (Norte, Nordeste...). Nula se o município não foi reconhecido. |
| `tem_compra` | `boolean` | Tem papel de fornecedor (`supplier_rank > 0`); `false` = só no catálogo de fornecedores. |
| `ativo` | `boolean` | Registro ativo no ERP (`active`). O Odoo arquiva em vez de apagar. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.usuario`

Usuários do ERP (vendedores, compradores e administradores) pseudonimizados. 1 linha por usuário.

- **Origem:** `bronze.res_users` + `sale_order` e `purchase_order` (papéis) + `silver.parceiro` + salt.
- **Linhas na entrega de 30/09:** 29.
- **Propriedades:** `camada = silver`, `dominio = cadastros`, `contem_pii = pseudonimizada`.
- **Expectations:** `parceiro_do_usuario_presente` (para a pipeline): `parceiro_id IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `usuario_id` | `bigint` | Id do usuário (`res_users.id`). Chave. |
| `parceiro_id` | `bigint` | Parceiro do usuário. |
| `apelido` | `string` | Pseudônimo `Usuário <id>`. |
| `login_hash` | `string` | SHA-256 do login (minúsculas, sem espaços nas pontas) com salt. |
| `ativo` | `boolean` | Registro ativo no ERP (`active`). O Odoo arquiva em vez de apagar. |
| `eh_vendedor` | `boolean` | É vendedor de algum pedido de venda. |
| `eh_comprador` | `boolean` | É comprador de algum pedido de compra. |
| `criado_em_utc` | `timestamp_ntz` | Criação do registro no ERP (`create_date`), em UTC. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

## Estoque

### `silver.movimento_estoque`

Movimentações de estoque limpas, 1 linha por movimento. Só estado done altera o estoque. Datas impossíveis corrigidas pela write_date (data_corrigida).

- **Origem:** `bronze.stock_move` + `silver.local_estoque` + `silver.cd` + `silver.parametros_execucao`.
- **Linhas na entrega de 30/09:** 1.715.361.
- **Propriedades:** `camada = silver`, `dominio = estoque`, `contem_pii = nao`.
- **Expectations:** `tipo_classificado` (para a pipeline): `tipo_movimento IS NOT NULL`; `data_concluida_no_periodo` (para a pipeline): `NOT afeta_estoque OR dia_movimento BETWEEN DATE'2022-12-31' AND data_corte`; `quantidade_nao_negativa` (barra a linha (quarantine)): `quantidade >= 0`; `quantidade_demandada_nao_negativa` (barra a linha (quarantine)): `quantidade_demandada >= 0`; `produto_presente` (barra a linha (quarantine)): `produto_id IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `movimento_id` | `bigint` | Id do movimento (`stock_move.id`). Chave. |
| `produto_id` | `bigint` | Variante do produto (`product_product.id`). Chave para `silver.produto`. |
| `quantidade` | `decimal(18,3)` | Quantidade movimentada (`quantity`). Nos movimentos pendentes de entrada é 0. |
| `quantidade_demandada` | `decimal(18,3)` | Quantidade pedida (`product_uom_qty`). É ela que mede o pendente de compra. |
| `estado` | `string` | Estado no ERP (`state`), como veio. |
| `afeta_estoque` | `boolean` | Movimento concluído (`state = 'done'`): só ele altera o estoque. |
| `eh_pendente` | `boolean` | Estado `assigned`, `confirmed` ou `partially_available`. |
| `tipo_movimento` | `string` | `compra_recebida`, `venda_entregue`, `devolucao_cliente`, `ajuste_entrada`, `perda_sucata`, `ajuste_saida`, `devolucao_fornecedor` ou `transferencia`, pelo uso dos locais de origem e destino. |
| `local_origem_id` | `bigint` | Local de origem. |
| `local_destino_id` | `bigint` | Local de destino. |
| `uso_origem` | `string` | Uso do local de origem. |
| `uso_destino` | `string` | Uso do local de destino. |
| `cd_origem_id` | `bigint` | CD do local de origem (nulo fora de CD). |
| `cd_destino_id` | `bigint` | CD do local de destino. |
| `cd_id` | `bigint` | CD do fato: o de destino, senão o de origem. |
| `fuso` | `string` | Fuso do CD do fato (de `silver.cd`; `projeto_erp.fuso_padrao` quando o CD não é conhecido). |
| `data_movimento_utc` | `timestamp_ntz` | Data do movimento (`date`, ou `write_date` quando a data é impossível), em UTC. |
| `data_movimento_local` | `timestamp_ntz` | A mesma data no fuso do CD. |
| `dia_movimento` | `date` | Dia do movimento no fuso do CD. |
| `data_corrigida` | `boolean` | A `date` original estava fora do período (antes do início da operação ou depois do corte) e foi trocada pela `write_date`. |
| `data_prazo_utc` | `timestamp_ntz` | Prazo (`date_deadline`), em UTC. |
| `referencia` | `string` | Referência do documento de estoque (`reference`). |
| `documento_origem` | `string` | Documento de origem (`origin`), por exemplo o número do pedido. |
| `tipo_operacao_id` | `bigint` | Tipo de operação de estoque. Chave para `silver.tipo_operacao`. |
| `item_venda_id` | `bigint` | Linha de venda que gerou o movimento. |
| `item_compra_id` | `bigint` | Linha de compra que gerou o movimento. |
| `eh_inventario` | `boolean` | Movimento de inventário (`is_inventory`). |
| `preco_unitario` | `decimal(18,4)` | Custo unitário do movimento (`price_unit`). |
| `data_corte` | `date` | Data de corte da entrega mais recente, usada no limite das datas. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.razao_estoque`

Razão de estoque: 1 linha por movimento concluído e CD afetado, com quantidade positiva na entrada e negativa na saída.

- **Origem:** `silver.movimento_estoque` (só concluídos).
- **Linhas na entrega de 30/09:** 1.623.725.
- **Propriedades:** `camada = silver`, `dominio = estoque`, `contem_pii = nao`.
- **Expectations:** `local_interno_presente` (para a pipeline): `local_id IS NOT NULL AND cd_id IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `movimento_id` | `bigint` | Movimento de origem. Chave junto com `cd_id`. |
| `produto_id` | `bigint` | Variante do produto (`product_product.id`). Chave para `silver.produto`. |
| `tipo_movimento` | `string` | Tipo do movimento. |
| `dia_movimento` | `date` | Dia no fuso do CD. |
| `data_movimento_local` | `timestamp_ntz` | Data e hora no fuso do CD. |
| `item_venda_id` | `bigint` | Linha de venda, quando houver. |
| `item_compra_id` | `bigint` | Linha de compra, quando houver. |
| `local_id` | `bigint` | Local interno afetado. |
| `cd_id` | `bigint` | CD afetado. Uma transferência entre CDs gera 2 linhas. |
| `quantidade_sinalizada` | `decimal(18,3)` | Positiva na entrada no CD, negativa na saída. A soma por produto × local é o estoque físico. |

### `silver.saldo_estoque`

Saldo atual do ERP (stock_quant da entrega mais recente). 1 linha por produto x local. Produto sem linha tem estoque zero.

- **Origem:** `bronze.stock_quant` (só a extração mais recente) + `silver.local_estoque`.
- **Linhas na entrega de 30/09:** 1.919.
- **Propriedades:** `camada = silver`, `dominio = estoque`, `contem_pii = nao`.
- **Expectations:** `produto_presente` (para a pipeline): `produto_id IS NOT NULL`; `local_conhecido` (para a pipeline): `uso IS NOT NULL`; `saldo_em_local_interno` (só registra): `uso = 'internal' AND cd_id IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `produto_id` | `bigint` | Variante do produto (`product_product.id`). Chave para `silver.produto`. |
| `local_id` | `bigint` | Local de estoque. Chave para `silver.local_estoque`. |
| `uso` | `string` | Uso do local. |
| `cd_id` | `bigint` | CD (`stock_warehouse.id`). Chave para `silver.cd`. |
| `estoque_fisico` | `decimal(18,3)` | Quantidade em estoque (`quantity`). |
| `estoque_reservado` | `decimal(18,3)` | Reservado para saídas pendentes (`reserved_quantity`). |
| `estoque_disponivel` | `decimal(19,3)` | Físico − reservado. |
| `entrada_em_utc` | `timestamp_ntz` | Entrada do lote no local (`in_date`), em UTC. |
| `data_inventario` | `date` | Próxima contagem programada (`inventory_date`). |
| `atualizado_em_utc` | `timestamp_ntz` | Última alteração no ERP (`write_date`), em UTC. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.regra_reposicao`

Regras de reposição (estoque mínimo e máximo) por produto e CD. 1 linha por regra.

- **Origem:** `bronze.stock_warehouse_orderpoint`.
- **Linhas na entrega de 30/09:** 2.011.
- **Propriedades:** `camada = silver`, `dominio = estoque`, `contem_pii = nao`.
- **Expectations:** `produto_presente` (para a pipeline): `produto_id IS NOT NULL`; `cd_presente` (para a pipeline): `cd_id IS NOT NULL`; `minimo_ate_maximo` (só registra): `estoque_minimo <= estoque_maximo`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `regra_id` | `bigint` | Id da regra (`stock_warehouse_orderpoint.id`). Chave. |
| `produto_id` | `bigint` | Variante do produto (`product_product.id`). Chave para `silver.produto`. |
| `cd_id` | `bigint` | CD (`stock_warehouse.id`). Chave para `silver.cd`. |
| `local_id` | `bigint` | Local da regra. |
| `estoque_minimo` | `decimal(18,3)` | Estoque mínimo (`product_min_qty`). |
| `estoque_maximo` | `decimal(18,3)` | Estoque máximo (`product_max_qty`). |
| `multiplo_compra` | `decimal(18,3)` | Múltiplo de compra (`qty_multiple`). |
| `gatilho` | `string` | `auto` ou `manual` (`trigger`). |
| `ativo` | `boolean` | Registro ativo no ERP (`active`). O Odoo arquiva em vez de apagar. |
| `criado_em_utc` | `timestamp_ntz` | Criação do registro no ERP (`create_date`), em UTC. |
| `revisada_em_utc` | `timestamp_ntz` | Última alteração da regra, em UTC. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

## Vendas

### `silver.pedido_venda`

Pedidos de venda com cliente consolidado e datas no fuso do CD que atende. 1 linha por pedido.

- **Origem:** `bronze.sale_order` + `silver.mapa_cliente` + `silver.parceiro` + `silver.cd`.
- **Linhas na entrega de 30/09:** 248.073.
- **Propriedades:** `camada = silver`, `dominio = vendas`, `contem_pii = nao`.
- **Expectations:** `cliente_mapeado` (para a pipeline): `cliente_id IS NOT NULL`; `parceiro_com_papel_cliente` (só registra): `parceiro_tem_papel_cliente`; `confirmada_com_status_entrega` (só registra): `NOT eh_venda_confirmada OR status_entrega IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `pedido_venda_id` | `bigint` | Id do pedido (`sale_order.id`). Chave. |
| `numero` | `string` | Número do documento no ERP (`name`). |
| `parceiro_id` | `bigint` | Cadastro do ERP que fez o pedido. |
| `cliente_id` | `bigint` | Cliente consolidado. Chave para `silver.cliente`. |
| `vendedor_id` | `bigint` | Vendedor (`user_id`). |
| `cd_id` | `bigint` | CD que atende (`warehouse_id`). |
| `fuso` | `string` | Fuso do CD do fato (de `silver.cd`; `projeto_erp.fuso_padrao` quando o CD não é conhecido). |
| `estado` | `string` | Estado no ERP (`state`), como veio. |
| `eh_venda_confirmada` | `boolean` | Pedido de venda confirmado (`state = 'sale'`). |
| `eh_cotacao` | `boolean` | Rascunho ou cotação enviada (`state IN ('draft', 'sent')`). |
| `eh_cancelado` | `boolean` | Cancelado (`state = 'cancel'`). |
| `data_pedido_utc` | `timestamp_ntz` | Data do pedido (`date_order`), em UTC. |
| `data_pedido_local` | `timestamp_ntz` | A mesma data no fuso do CD. |
| `dia_pedido` | `date` | Dia do pedido no fuso do CD. |
| `data_compromisso_utc` | `timestamp_ntz` | Data de entrega prometida (`commitment_date`), em UTC. |
| `data_compromisso_local` | `timestamp_ntz` | A mesma data no fuso do CD. |
| `canal_venda` | `string` | Canal de venda (`x_studio_canal_venda`). |
| `status_entrega` | `string` | Situação da entrega (`delivery_status`). Nula em 456 pedidos confirmados (expectation). |
| `status_faturamento` | `string` | Situação de faturamento (`invoice_status`), como veio. |
| `valor_sem_impostos` | `decimal(18,2)` | Valor sem impostos (`amount_untaxed`), em R$. |
| `valor_impostos` | `decimal(18,2)` | Impostos (`amount_tax` / `price_tax`), em R$. |
| `valor_total` | `decimal(18,2)` | Valor total (`amount_total` / `price_total`), em R$. |
| `parceiro_tem_papel_cliente` | `boolean` | O cadastro tem `customer_rank > 0` (18 pedidos sem esse papel). |
| `criado_em_utc` | `timestamp_ntz` | Criação do registro no ERP (`create_date`), em UTC. |
| `atualizado_em_utc` | `timestamp_ntz` | Última alteração no ERP (`write_date`), em UTC. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.item_venda`

Itens de venda (produto ou serviço), com dados do pedido copiados para a gold. 1 linha por linha de produto. Linhas de observação e seção (display_type preenchido) ficam fora.

- **Origem:** `bronze.sale_order_line` + `silver.pedido_venda` + `silver.produto`.
- **Linhas na entrega de 30/09:** 1.562.865.
- **Propriedades:** `camada = silver`, `dominio = vendas`, `contem_pii = nao`.
- **Expectations:** `produto_presente` (para a pipeline): `produto_id IS NOT NULL`; `pedido_presente` (para a pipeline): `pedido_venda_id IS NOT NULL`; `entregue_ate_o_pedido` (só registra): `qtd_nao_entregue >= 0`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `item_venda_id` | `bigint` | Id da linha (`sale_order_line.id`). Chave. |
| `pedido_venda_id` | `bigint` | Pedido. |
| `produto_id` | `bigint` | Variante do produto (`product_product.id`). Chave para `silver.produto`. |
| `descricao` | `string` | Descrição da linha no pedido (`name`). |
| `qtd_pedida` | `decimal(18,3)` | Quantidade pedida (`product_uom_qty`). |
| `qtd_entregue` | `decimal(18,3)` | Quantidade entregue (`qty_delivered`). Bate com entregas − devoluções (`ops.dq_entregue`). |
| `qtd_faturada` | `decimal(18,3)` | Quantidade faturada. |
| `qtd_nao_entregue` | `decimal(19,3)` | Pedida − entregue. |
| `preco_unitario` | `decimal(18,4)` | Preço unitário (`price_unit`), em R$. |
| `desconto_pct` | `decimal(9,4)` | Desconto, em %. |
| `valor_subtotal` | `decimal(18,2)` | Subtotal da linha sem impostos (`price_subtotal`), em R$. |
| `valor_impostos` | `decimal(18,2)` | Impostos (`amount_tax` / `price_tax`), em R$. |
| `valor_total` | `decimal(18,2)` | Valor total (`amount_total` / `price_total`), em R$. |
| `estado` | `string` | Estado da linha. |
| `eh_servico` | `boolean` | Produto do tipo serviço (não gera movimento de estoque). |
| `eh_bonificacao` | `boolean` | Mercadoria com preço 0 (bonificação). Conta na demanda. |
| `eh_venda_confirmada` | `boolean` | Copiado do pedido. |
| `cliente_id` | `bigint` | Copiado do pedido. |
| `cd_id` | `bigint` | Copiado do pedido. |
| `dia_pedido` | `date` | Copiado do pedido (fuso do CD). |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

## Compras

### `silver.pedido_compra`

Pedidos de compra com CD de recebimento e datas no fuso desse CD. 1 linha por pedido.

- **Origem:** `bronze.purchase_order` + `silver.tipo_operacao` + `silver.cd`.
- **Linhas na entrega de 30/09:** 54.246.
- **Propriedades:** `camada = silver`, `dominio = compras`, `contem_pii = nao`.
- **Expectations:** `fornecedor_presente` (para a pipeline): `fornecedor_id IS NOT NULL`; `prevista_depois_do_pedido` (só registra): `NOT prevista_antes_do_pedido`; `cd_identificado` (só registra): `cd_id IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `pedido_compra_id` | `bigint` | Id do pedido (`purchase_order.id`). Chave. |
| `numero` | `string` | Número do documento no ERP (`name`). |
| `fornecedor_id` | `bigint` | Fornecedor (`res_partner.id`). Chave para `silver.fornecedor`. |
| `ref_fornecedor` | `string` | Referência do fornecedor (`partner_ref`). |
| `estado` | `string` | Estado no ERP (`state`), como veio. |
| `eh_confirmado` | `boolean` | Pedido de compra confirmado (`state IN ('purchase', 'done')`). |
| `eh_cotacao` | `boolean` | Rascunho ou cotação enviada (`state IN ('draft', 'sent')`). |
| `eh_cancelado` | `boolean` | Cancelado (`state = 'cancel'`). |
| `tipo_operacao_id` | `bigint` | Tipo de operação de estoque. Chave para `silver.tipo_operacao`. |
| `cd_id` | `bigint` | CD de recebimento, pelo tipo de operação do pedido. |
| `fuso` | `string` | Fuso do CD do fato (de `silver.cd`; `projeto_erp.fuso_padrao` quando o CD não é conhecido). |
| `data_pedido_utc` | `timestamp_ntz` | Data do pedido, em UTC. |
| `data_pedido_local` | `timestamp_ntz` | A mesma data no fuso do CD. |
| `dia_pedido` | `date` | Dia do pedido no fuso do CD. |
| `data_aprovacao_utc` | `timestamp_ntz` | Aprovação (`date_approve`), em UTC. |
| `data_aprovacao_local` | `timestamp_ntz` | Aprovação do pedido de compra no fuso do CD. |
| `data_prevista_utc` | `timestamp_ntz` | Chegada prevista (`date_planned`), em UTC. |
| `data_prevista_local` | `timestamp_ntz` | A mesma data no fuso do CD. |
| `dia_previsto` | `date` | Dia previsto de chegada no fuso do CD (`date_planned`). |
| `comprador_id` | `bigint` | Comprador (`user_id`). |
| `condicao_pagamento_id` | `bigint` | Condição de pagamento. Chave para `silver.condicao_pagamento`. |
| `origem` | `string` | Documento de origem (`origin`), por exemplo a regra de reposição. |
| `valor_sem_impostos` | `decimal(18,2)` | Valor sem impostos (`amount_untaxed`), em R$. |
| `valor_impostos` | `decimal(18,2)` | Impostos (`amount_tax` / `price_tax`), em R$. |
| `valor_total` | `decimal(18,2)` | Valor total (`amount_total` / `price_total`), em R$. |
| `status_recebimento` | `string` | Situação do recebimento (`receipt_status`). |
| `status_faturamento` | `string` | Situação de faturamento (`invoice_status`), como veio. |
| `prevista_antes_do_pedido` | `boolean` | Chegada prevista antes da data do pedido (162 pedidos; expectation). |
| `criado_em_utc` | `timestamp_ntz` | Criação do registro no ERP (`create_date`), em UTC. |
| `atualizado_em_utc` | `timestamp_ntz` | Última alteração no ERP (`write_date`), em UTC. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.item_compra`

Itens de compra com o que falta chegar (qtd_pendente) e o saldo cancelado, medidos pelos movimentos de estoque. 1 linha por linha de produto do pedido.

- **Origem:** `bronze.purchase_order_line` + `silver.pedido_compra` + `silver.movimento_estoque`.
- **Linhas na entrega de 30/09:** 145.997.
- **Propriedades:** `camada = silver`, `dominio = compras`, `contem_pii = nao`.
- **Expectations:** `produto_presente` (para a pipeline): `produto_id IS NOT NULL`; `pedido_presente` (para a pipeline): `pedido_compra_id IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `item_compra_id` | `bigint` | Id da linha (`purchase_order_line.id`). Chave. |
| `pedido_compra_id` | `bigint` | Pedido. |
| `produto_id` | `bigint` | Variante do produto (`product_product.id`). Chave para `silver.produto`. |
| `descricao` | `string` | Descrição da linha no pedido (`name`). |
| `qtd_pedida` | `decimal(18,3)` | Quantidade pedida (`product_qty`). |
| `qtd_recebida` | `decimal(18,3)` | Quantidade recebida (`qty_received`). Bate com os recebimentos (`ops.dq_recebido`). |
| `qtd_faturada` | `decimal(18,3)` | Quantidade faturada. |
| `qtd_pendente` | `decimal(18,3)` | **O que falta chegar**: soma de `quantidade_demandada` dos movimentos de recebimento pendentes. Nunca use pedida − recebida. |
| `qtd_saldo_cancelado` | `decimal(18,3)` | Quantidade dos recebimentos cancelados (não vai chegar). |
| `preco_unitario` | `decimal(18,4)` | Preço unitário (`price_unit`), em R$. |
| `valor_subtotal` | `decimal(18,2)` | Subtotal da linha sem impostos (`price_subtotal`), em R$. |
| `valor_impostos` | `decimal(18,2)` | Impostos (`amount_tax` / `price_tax`), em R$. |
| `valor_total` | `decimal(18,2)` | Valor total (`amount_total` / `price_total`), em R$. |
| `data_prevista_utc` | `timestamp_ntz` | Chegada prevista da linha, em UTC. |
| `data_prevista_local` | `timestamp_ntz` | A mesma data no fuso do CD. |
| `dia_previsto` | `date` | Dia previsto de chegada no fuso do CD (`date_planned`). |
| `regra_reposicao_id` | `bigint` | Regra de reposição que gerou a linha (`orderpoint_id`). |
| `estado` | `string` | Estado da linha. |
| `fornecedor_id` | `bigint` | Copiado do pedido. |
| `cd_id` | `bigint` | Copiado do pedido. |
| `eh_confirmado` | `boolean` | Copiado do pedido. |
| `data_aprovacao_local` | `timestamp_ntz` | Aprovação do pedido de compra no fuso do CD. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.recebimento_compra`

Recebimentos de compra concluídos, com atraso em dias contra a data prevista da linha. 1 linha por movimento compra_recebida concluído.

- **Origem:** `silver.movimento_estoque` + `silver.item_compra`.
- **Linhas na entrega de 30/09:** 144.353.
- **Propriedades:** `camada = silver`, `dominio = compras`, `contem_pii = nao`.
- **Expectations:** `recebimento_com_item_de_compra` (só registra): `item_compra_id IS NOT NULL AND pedido_compra_id IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `recebimento_id` | `bigint` | Movimento de recebimento (`movimento_id`). Chave. |
| `item_compra_id` | `bigint` | Linha de compra recebida. |
| `pedido_compra_id` | `bigint` | Pedido de compra. |
| `produto_id` | `bigint` | Variante do produto (`product_product.id`). Chave para `silver.produto`. |
| `cd_id` | `bigint` | CD (`stock_warehouse.id`). Chave para `silver.cd`. |
| `fornecedor_id` | `bigint` | Fornecedor (`res_partner.id`). Chave para `silver.fornecedor`. |
| `quantidade` | `decimal(18,3)` | Quantidade recebida. |
| `data_recebimento_local` | `timestamp_ntz` | Recebimento no fuso do CD. |
| `dia_recebimento` | `date` | Dia do recebimento no fuso do CD. |
| `dia_previsto` | `date` | Dia previsto da linha de compra. |
| `dias_atraso` | `int` | Dia do recebimento − dia previsto (negativo = adiantado). |
| `data_aprovacao_local` | `timestamp_ntz` | Aprovação do pedido de compra no fuso do CD. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

## Financeiro a pagar

### `silver.titulo_pagar`

Faturas de fornecedor (account_move in_invoice), com o pedido de compra de origem. 1 linha por fatura.

- **Origem:** `bronze.account_move` (`move_type = 'in_invoice'`) + `silver.pedido_compra`.
- **Linhas na entrega de 30/09:** 93.039.
- **Propriedades:** `camada = silver`, `dominio = financeiro`, `contem_pii = nao`.
- **Expectations:** `fornecedor_presente` (para a pipeline): `fornecedor_id IS NOT NULL`; `nf_unica_por_fornecedor` (só registra): `NOT nf_repetida`; `pedido_de_origem_encontrado` (só registra): `pedido_compra_numero IS NULL OR pedido_compra_id IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `titulo_id` | `bigint` | Id da fatura (`account_move.id`). Chave. |
| `numero` | `string` | Número contábil (nulo enquanto a fatura é rascunho, `name = '/'`). |
| `fornecedor_id` | `bigint` | Fornecedor (`res_partner.id`). Chave para `silver.fornecedor`. |
| `numero_nf` | `string` | Número da nota fiscal do fornecedor (`ref`). |
| `data_emissao` | `date` | Data da fatura (`invoice_date`). |
| `data_vencimento` | `date` | Vencimento da fatura (`invoice_date_due`). |
| `data_lancamento` | `date` | Data contábil (`date`). |
| `pedido_compra_numero` | `string` | Número do pedido de origem (`invoice_origin`). |
| `pedido_compra_id` | `bigint` | Pedido de compra achado pelo número. |
| `condicao_pagamento_id` | `bigint` | Condição de pagamento. Chave para `silver.condicao_pagamento`. |
| `valor_sem_impostos` | `decimal(18,2)` | Valor sem impostos (`amount_untaxed`), em R$. |
| `valor_impostos` | `decimal(18,2)` | Impostos (`amount_tax` / `price_tax`), em R$. |
| `valor_total` | `decimal(18,2)` | Valor total (`amount_total` / `price_total`), em R$. |
| `saldo_aberto` | `decimal(18,2)` | Saldo a pagar (`amount_residual`), em R$. |
| `situacao_pagamento` | `string` | Situação do pagamento (`payment_state`). |
| `estado` | `string` | Estado no ERP (`state`), como veio. |
| `eh_rascunho` | `boolean` | Lançamento em rascunho (`draft`): fica fora de saldos e vencidos. |
| `nf_repetida` | `boolean` | Fatura lançada com o mesmo fornecedor e NF de outra fatura lançada (218 faturas; expectation). |
| `criado_em_utc` | `timestamp_ntz` | Criação do registro no ERP (`create_date`), em UTC. |
| `atualizado_em_utc` | `timestamp_ntz` | Última alteração no ERP (`write_date`), em UTC. |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.parcela_pagar`

Parcelas a pagar das faturas de fornecedor (linhas a crédito da conta de fornecedores). 1 linha por parcela. Vencida é calculada na gold, contra a data de referência.

- **Origem:** `bronze.account_move_line` (conta de fornecedores, crédito > 0).
- **Linhas na entrega de 30/09:** 133.386.
- **Propriedades:** `camada = silver`, `dominio = financeiro`, `contem_pii = nao`.
- **Expectations:** `titulo_presente` (para a pipeline): `titulo_id IS NOT NULL`; `saldo_ate_o_valor` (para a pipeline): `saldo_aberto BETWEEN 0 AND valor_parcela`; `parcela_com_vencimento` (só registra): `NOT sem_vencimento`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `parcela_id` | `bigint` | Id da linha contábil (`account_move_line.id`). Chave. |
| `titulo_id` | `bigint` | Fatura. |
| `fornecedor_id` | `bigint` | Fornecedor (`res_partner.id`). Chave para `silver.fornecedor`. |
| `data_vencimento` | `date` | Vencimento da parcela (`date_maturity`). Vencida = `data_vencimento < data_referencia`, calculada na gold. |
| `valor_parcela` | `decimal(18,2)` | Valor da parcela (`credit`), em R$. |
| `saldo_aberto` | `decimal(18,2)` | Saldo a pagar (`-amount_residual`), entre 0 e o valor da parcela. |
| `conciliacao` | `string` | Código de conciliação do Odoo (`matching_number`). Prefixo `P` = conciliação parcial. |
| `conciliada` | `boolean` | Parcela totalmente paga (`reconciled`). |
| `eh_rascunho` | `boolean` | Lançamento em rascunho (`draft`): fica fora de saldos e vencidos. |
| `sem_vencimento` | `boolean` | Parcela sem `date_maturity` (6 parcelas; expectation). |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

### `silver.pagamento`

Pagamentos a fornecedores (linhas a débito da conta de fornecedores). 1 linha por baixa.

- **Origem:** `bronze.account_move_line` (conta de fornecedores, débito > 0).
- **Linhas na entrega de 30/09:** 134.383.
- **Propriedades:** `camada = silver`, `dominio = financeiro`, `contem_pii = nao`.
- **Expectations:** `fornecedor_presente` (para a pipeline): `fornecedor_id IS NOT NULL`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `pagamento_id` | `bigint` | Id da linha contábil. Chave. |
| `lancamento_id` | `bigint` | Lançamento do pagamento (`move_id`). |
| `numero_lancamento` | `string` | Número do lançamento (`move_name`). |
| `fornecedor_id` | `bigint` | Fornecedor (`res_partner.id`). Chave para `silver.fornecedor`. |
| `data_pagamento` | `date` | Data do pagamento (`date`). |
| `valor_pago` | `decimal(18,2)` | Valor baixado (`debit`), em R$. |
| `conciliacao` | `string` | Código de conciliação do Odoo (`matching_number`). Prefixo `P` = conciliação parcial. |
| `eh_parcial` | `boolean` | Conciliação parcial (código com prefixo `P`). |
| `_extracao` | `string` | Entrega de origem da linha (`AAAA-MM-DD`), herdada da bronze. |
| `_arquivo_origem` | `string` | Caminho do parquet de origem no volume, herdado da bronze. |

## Tabelas de controle em `ops`

### `ops.quarentena_movimento_estoque`

Movimentos de estoque barrados na silver, com o motivo. 1 linha por movimento barrado. Todos têm um gêmeo correto no mesmo documento.

- **Origem:** `bronze.stock_move` (as linhas barradas em `movimento_estoque`).
- **Linhas na entrega de 30/09:** 165.
- **Propriedades:** `camada = ops`, `dominio = estoque`, `contem_pii = nao`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `id`, `name`, `reference`, `origin`, `product_id`, `product_uom_qty`, `quantity`, `product_uom`, `location_id`, `location_dest_id`, `picking_type_id`, `state`, `date`, `date_deadline`, `purchase_line_id`, `sale_line_id`, `warehouse_id`, `price_unit`, `is_inventory`, `create_date`, `write_date`, `_extracao`, `_arquivo_origem` | como na bronze | Colunas do `stock_move`, sem transformação, para investigar o registro barrado. |
| `motivo` | `string` | `quantidade_negativa`, `produto_nulo` ou `quantidade_demandada_negativa`, nessa ordem de prioridade. Na entrega de 30/09: 71, 90 e 4. |

### `ops.cidade_nao_reconhecida`

Grafias de cidade que não casaram com o IBGE, para revisão. 1 linha por grafia e UF. Corrigir em utilities/referencias.py (APELIDOS_CIDADE).

- **Origem:** `silver.parceiro`.
- **Linhas na entrega de 30/09:** 0.
- **Propriedades:** `camada = ops`, `dominio = cadastros`, `contem_pii = nao`.

| Coluna | Tipo | Descrição |
| --- | --- | --- |
| `cidade_informada` | `string` | Grafia digitada que não casou com o IBGE. |
| `uf` | `string` | UF do cadastro. |
| `qtd_parceiros` | `bigint` | Parceiros com essa grafia e UF. |
