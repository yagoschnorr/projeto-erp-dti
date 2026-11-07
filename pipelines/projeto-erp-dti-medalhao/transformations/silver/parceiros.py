from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from utilities.referencias import APELIDOS_CIDADE
from utilities.transformacoes import (
    COLUNAS_RASTREIO, email_valido, hash_com_salt, mascarar_documento, normalizar_email,
    preparar, reconhecer_municipio, so_digitos,
)

CAT = spark.conf.get("projeto_erp.catalogo")

PROPRIEDADES = {
    "camada": "silver", "dominio": "cadastros", "contem_pii": "pseudonimizada",
    "delta.feature.timestampNTZ": "supported",
}


def controle():
    return spark.read.table(f"{CAT}.silver.extracao")


def salt():
    return spark.read.table(f"{CAT}.ops.config_seguranca").select(F.col("salt").alias("_salt"))


@dp.materialized_view(
    name=f"{CAT}.silver.parceiro",
    comment="Parceiros do ERP (clientes, fornecedores, contatos e usuários) com dados pessoais pseudonimizados. 1 linha por parceiro.",
    table_properties=PROPRIEDADES,
)
@dp.expect("documento_com_tamanho_valido", "NOT tem_documento OR tipo_pessoa IS NOT NULL")
@dp.expect("email_com_formato_valido", "email_hash IS NULL OR email_valido")
@dp.expect("cidade_reconhecida_no_ibge", "cidade_informada IS NULL OR cidade_reconhecida")
def parceiro():
    c = controle()
    p = preparar(spark.read.table(f"{CAT}.bronze.res_partner"), c)
    uf = spark.read.table(f"{CAT}.silver.uf").select(F.col("uf_id").alias("_uf_id"), F.col("sigla").alias("_uf_cadastro"))
    municipios = spark.read.table(f"{CAT}.silver.municipio").select(
        "municipio_id", F.col("nome").alias("municipio_nome"), F.col("uf").alias("municipio_uf"),
        F.col("regiao").alias("municipio_regiao"), F.col("chave").alias("municipio_chave"),
    )
    apelidos = spark.createDataFrame(
        [(chave, sigla, mid) for (chave, sigla), mid in APELIDOS_CIDADE.items()],
        "apelido_chave string, apelido_uf string, apelido_municipio_id bigint",
    )
    usuarios = (
        preparar(spark.read.table(f"{CAT}.bronze.res_users"), c)
        .groupBy(F.col("partner_id").alias("_pid_usuario"))
        .agg(F.min("id").alias("_usuario_id"))
    )
    fornecedores_catalogo = preparar(spark.read.table(f"{CAT}.bronze.product_supplierinfo"), c).select(
        F.col("partner_id").alias("_pid_catalogo")
    ).distinct()
    com_venda = preparar(spark.read.table(f"{CAT}.bronze.sale_order"), c).select(
        F.col("partner_id").alias("_pid_venda")
    ).distinct()

    base = (
        p.withColumn("_doc", so_digitos("vat"))
        .withColumn("_email", normalizar_email("email"))
        .withColumn("_fone", so_digitos("phone"))
        .crossJoin(salt())
        .join(uf, F.col("state_id") == F.col("_uf_id"), "left")
        .join(usuarios, F.col("id") == F.col("_pid_usuario"), "left")
        .join(fornecedores_catalogo, F.col("id") == F.col("_pid_catalogo"), "left")
        .join(com_venda, F.col("id") == F.col("_pid_venda"), "left")
    )
    base = reconhecer_municipio(base, "city", "_uf_cadastro", municipios, apelidos)

    eh_usuario = F.col("_pid_usuario").isNotNull()
    eh_contato = F.col("parent_id").isNotNull()
    tipo_pessoa = F.when(F.length("_doc") == 11, "PF").when(F.length("_doc") == 14, "PJ")
    nome_exibicao = (
        F.when(F.col("is_company"), F.col("name"))
        .when(eh_usuario, F.format_string("Usuário %d", F.col("_usuario_id")))
        .when(eh_contato, F.format_string("Contato %d", F.col("id")))
        .when(tipo_pessoa == "PF", F.format_string("Cliente PF %d", F.col("id")))
        .otherwise(F.format_string("Pessoa %d", F.col("id")))
    )

    return base.select(
        F.col("id").cast("bigint").alias("parceiro_id"),
        F.col("parent_id").cast("bigint").alias("parceiro_pai_id"),
        F.col("is_company").alias("eh_empresa"),
        (F.col("customer_rank") > 0).alias("eh_cliente_erp"),
        F.col("_pid_venda").isNotNull().alias("tem_pedido_venda"),
        ((F.col("customer_rank") > 0) | F.col("_pid_venda").isNotNull()).alias("eh_cliente"),
        ((F.col("supplier_rank") > 0) | F.col("_pid_catalogo").isNotNull()).alias("eh_fornecedor"),
        (F.col("supplier_rank") > 0).alias("tem_compra"),
        eh_contato.alias("eh_contato"),
        eh_usuario.alias("eh_usuario"),
        tipo_pessoa.alias("tipo_pessoa"),
        F.col("_doc").isNotNull().alias("tem_documento"),
        hash_com_salt("_doc", F.col("_salt")).alias("documento_hash"),
        mascarar_documento("_doc").alias("documento_mascarado"),
        nome_exibicao.alias("nome_exibicao"),
        hash_com_salt("_email", F.col("_salt")).alias("email_hash"),
        email_valido("_email").alias("email_valido"),
        hash_com_salt("_fone", F.col("_salt")).alias("telefone_hash"),
        F.initcap(F.trim("city")).alias("cidade_informada"),
        "municipio_id", "cidade", "uf", "regiao", "cidade_reconhecida",
        F.col("x_studio_segmento").alias("segmento"),
        F.col("ref").alias("codigo_interno"),
        F.col("user_id").cast("bigint").alias("vendedor_id"),
        F.col("active").alias("ativo"),
        F.col("create_date").alias("criado_em_utc"),
        F.col("write_date").alias("atualizado_em_utc"),
        *COLUNAS_RASTREIO,
    )


@dp.materialized_view(
    name=f"{CAT}.silver.mapa_cliente",
    comment="Liga cada cadastro de cliente ao cliente consolidado: o cadastro mais antigo do mesmo documento. 1 linha por cadastro de cliente.",
    table_properties=PROPRIEDADES,
)
@dp.expect_or_fail("cliente_consolidado_presente", "cliente_id IS NOT NULL")
def mapa_cliente():
    clientes = spark.read.table(f"{CAT}.silver.parceiro").filter("eh_cliente")
    grupo = F.coalesce(F.col("documento_hash"), F.col("parceiro_id").cast("string"))
    w = Window.partitionBy(grupo).orderBy("criado_em_utc", "parceiro_id")
    return clientes.select(
        F.col("parceiro_id"),
        F.first("parceiro_id").over(w).alias("cliente_id"),
    )


@dp.materialized_view(
    name=f"{CAT}.silver.cliente",
    comment="Clientes consolidados (golden record por documento). 1 linha por cliente.",
    table_properties=PROPRIEDADES,
)
def cliente():
    p = spark.read.table(f"{CAT}.silver.parceiro")
    mapa = spark.read.table(f"{CAT}.silver.mapa_cliente")
    agregado = (
        mapa.join(p, "parceiro_id")
        .groupBy("cliente_id")
        .agg(
            F.count("*").alias("qtd_cadastros"),
            F.max(F.col("eh_cliente_erp").cast("int")).cast("boolean").alias("tem_papel_cliente_erp"),
            F.max(F.col("ativo").cast("int")).cast("boolean").alias("ativo"),
        )
    )
    principal = p.select(
        F.col("parceiro_id").alias("cliente_id"), "tipo_pessoa", "documento_hash", "documento_mascarado",
        "nome_exibicao", "segmento", "municipio_id", "cidade", "uf", "regiao", "vendedor_id", "criado_em_utc",
        *COLUNAS_RASTREIO,
    )
    return principal.join(agregado, "cliente_id")


@dp.materialized_view(
    name=f"{CAT}.silver.fornecedor",
    comment="Fornecedores: parceiros com compra ou presentes no catálogo de fornecedores do produto. 1 linha por fornecedor.",
    table_properties=PROPRIEDADES,
)
@dp.expect("fornecedor_eh_empresa", "eh_empresa")
def fornecedor():
    return spark.read.table(f"{CAT}.silver.parceiro").filter("eh_fornecedor").select(
        F.col("parceiro_id").alias("fornecedor_id"),
        F.col("nome_exibicao").alias("nome"),
        "eh_empresa",
        "documento_hash",
        "documento_mascarado",
        "municipio_id", "cidade", "uf", "regiao",
        "tem_compra",
        "ativo",
        *COLUNAS_RASTREIO,
    )


@dp.materialized_view(
    name=f"{CAT}.silver.usuario",
    comment="Usuários do ERP (vendedores, compradores e administradores) pseudonimizados. 1 linha por usuário.",
    table_properties=PROPRIEDADES,
)
@dp.expect_or_fail("parceiro_do_usuario_presente", "parceiro_id IS NOT NULL")
def usuario():
    c = controle()
    vendedores = preparar(spark.read.table(f"{CAT}.bronze.sale_order"), c).select(F.col("user_id").alias("_uid_venda")).distinct()
    compradores = preparar(spark.read.table(f"{CAT}.bronze.purchase_order"), c).select(F.col("user_id").alias("_uid_compra")).distinct()
    parceiros = spark.read.table(f"{CAT}.silver.parceiro").select(F.col("parceiro_id").alias("_parceiro_id"))
    return (
        preparar(spark.read.table(f"{CAT}.bronze.res_users"), c)
        .crossJoin(salt())
        .join(parceiros, F.col("partner_id") == F.col("_parceiro_id"), "left")
        .join(vendedores, F.col("id") == F.col("_uid_venda"), "left")
        .join(compradores, F.col("id") == F.col("_uid_compra"), "left")
        .withColumn("_login", F.lower(F.trim(F.col("login"))))
        .select(
            F.col("id").cast("bigint").alias("usuario_id"),
            F.col("_parceiro_id").cast("bigint").alias("parceiro_id"),
            F.format_string("Usuário %d", F.col("id")).alias("apelido"),
            hash_com_salt("_login", F.col("_salt")).alias("login_hash"),
            F.col("active").alias("ativo"),
            F.col("_uid_venda").isNotNull().alias("eh_vendedor"),
            F.col("_uid_compra").isNotNull().alias("eh_comprador"),
            F.col("create_date").alias("criado_em_utc"),
            *COLUNAS_RASTREIO,
        )
    )


@dp.materialized_view(
    name=f"{CAT}.ops.cidade_nao_reconhecida",
    comment="Grafias de cidade que não casaram com o IBGE, para revisão. 1 linha por grafia e UF. Corrigir em utilities/referencias.py (APELIDOS_CIDADE).",
    table_properties={"camada": "ops", "dominio": "cadastros", "contem_pii": "nao"},
)
def cidade_nao_reconhecida():
    return (
        spark.read.table(f"{CAT}.silver.parceiro")
        .filter("cidade_informada IS NOT NULL AND NOT cidade_reconhecida")
        .groupBy("cidade_informada", "uf")
        .agg(F.count("*").alias("qtd_parceiros"))
    )
