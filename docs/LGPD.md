# LGPD: dados pessoais no projeto

Como o projeto trata dados pessoais do ERP (item 8.4 da proposta).

## Declaração

Os dados do ERP usados no desafio são **fictícios**, gerados para simular uma distribuidora atacadista. Mesmo assim, o projeto os trata **como se fossem reais**: todo cuidado descrito aqui vale para os dados do desafio e valeria, sem mudança, para dados reais.

## Onde há dado pessoal

O dado pessoal está nos cadastros de parceiros (`res_partner`) e de usuários (`res_users`) do ERP. As demais tabelas só guardam ids de parceiros e usuários.

| Campo do ERP | Conteúdo | Pessoal? |
| --- | --- | --- |
| `res_partner.vat` | CPF ou CNPJ | sim (CPF); CNPJ tratado igual |
| `res_partner.email`, `phone` | contato | sim |
| `res_partner.name`, `complete_name` | nome | sim para pessoa física e contato; razão social de empresa não |
| `res_partner.street`, `street2`, `zip` | endereço | sim |
| `res_partner.function` | cargo do contato | sim |
| `res_partner.city`, `state_id` | cidade e UF | não sozinhos |
| `res_users.login` | login (em geral um e-mail) | sim |

## Tratamento por camada

| Camada | O que guarda | Quem acessa |
| --- | --- | --- |
| Volume `bronze.erp_raw` e schema `bronze` | os dados como vieram do ERP, inclusive os pessoais | só a equipe do projeto |
| Schema `silver` | dados pessoais pseudonimizados (abaixo) | só a equipe do projeto |
| Schema `gold` | só o que vem da silver, sem dado pessoal | equipe e consumidores (painel, Genie, banca) |
| Schema `ops` | controle da pipeline; inclui o salt em `ops.config_seguranca` | só a equipe do projeto |

## Tratamento por campo na silver

| Campo | Tratamento na silver | Coluna |
| --- | --- | --- |
| CPF / CNPJ | só dígitos → SHA-256 com salt; e masking que mantém só os 2 últimos dígitos | `documento_hash`, `documento_mascarado` |
| E-mail | minúsculas e sem espaços → SHA-256 com salt | `email_hash` (+ `email_valido`) |
| Telefone | só dígitos → SHA-256 com salt | `telefone_hash` |
| Login do usuário | minúsculas e sem espaços nas pontas → SHA-256 com salt | `usuario.login_hash` |
| Nome de pessoa física | pseudônimo estável: `Cliente PF <id>`, `Contato <id>`, `Usuário <id>` ou `Pessoa <id>` | `nome_exibicao`, `usuario.apelido` |
| Nome de empresa | mantido (razão social não é dado pessoal) | `nome_exibicao`, `fornecedor.nome` |
| Endereço, CEP, cargo, `complete_name` | não saem da bronze | — |
| Cidade e UF | mantidas e padronizadas pelo IBGE | `municipio_id`, `cidade`, `uf` |
| Movimentos da quarantine | colunas do `stock_move`, sem dado pessoal | `ops.quarentena_movimento_estoque` |

Por que hash **com salt**: CPF tem só 11 dígitos, então um hash sem salt pode ser revertido testando todos os CPFs possíveis. Com um salt secreto isso deixa de ser viável. O mesmo documento sempre gera o mesmo hash, o que permite consolidar clientes duplicados (`silver.cliente`) sem expor o documento.

Por que pseudônimo estável: `Cliente PF 4821` é sempre o mesmo cliente em todas as execuções e tabelas, então análises por cliente continuam possíveis sem nome.

As tabelas com hash ou pseudônimo têm a propriedade `contem_pii = pseudonimizada`: `silver.parceiro`, `mapa_cliente`, `cliente`, `fornecedor` e `usuario`. As demais têm `contem_pii = nao`.

## O salt

- Fica numa tabela de uma linha, `estoque.ops.config_seguranca`, criada **uma única vez** pelo `sql/00_setup.sql` com `CREATE TABLE IF NOT EXISTS` (um valor aleatório de 256 bits).
- A pipeline lê o salt dessa tabela. Ele **nunca** entra no repositório, no código, em notebook ou em mensagem.
- Recriar a tabela muda todos os hashes; por isso ela não é apagada nem recriada.
- O catálogo de teste `estoque_teste` tem o próprio salt (`sql/01_setup_estoque_teste.sql`): os hashes dos dois catálogos não se cruzam.

## Acesso

Permissões em `sql/10_permissoes.sql`:

| Grupo | Permissão |
| --- | --- |
| `equipe_projeto_erp_dti` | `ALL PRIVILEGES` nos catálogos `estoque` e `estoque_teste` |
| `consumidores_projeto_erp_dti` (painel, Genie, professores, banca) | `USE CATALOG` no `estoque` e `USE SCHEMA` + `SELECT` só no schema `gold` |

Nenhum consumidor recebe acesso a `bronze`, `silver`, `ops` ou ao volume `erp_raw`. A equipe, por ter `ALL PRIVILEGES` no catálogo, consegue ler o salt: o Unity Catalog não tem negação explícita por tabela. É uma escolha consciente para uma equipe pequena que mantém a pipeline; num ambiente real, o salt ficaria num secret scope e só a identidade que roda a pipeline o leria.

## Clientes de outros estados

Nada muda: CPF e CNPJ são nacionais, e cidade e UF não são dados pessoais. A prova da Etapa 12 (`notebooks/90_simular_entrega_incremental`) usa documentos fictícios (`00.000.090/0001-01`, `000.000.900-02`...) que não existem no ERP.

## Regras para quem mexe no projeto

1. Não commitar dados do ERP (parquets, zips, CSVs) nem notebooks com saída. O `.gitignore` cobre os arquivos; as saídas são limpas antes do commit.
2. Não consultar a bronze em painéis, no Genie ou em material de apresentação. Use a gold.
3. Não copiar o salt para fora de `ops.config_seguranca`.
4. Não reintroduzir na silver um campo que hoje fica só na bronze sem atualizar este documento.
