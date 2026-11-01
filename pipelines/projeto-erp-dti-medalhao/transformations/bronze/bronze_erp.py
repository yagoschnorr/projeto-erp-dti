from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.contratos_bronze import CONTRATOS

CAT = spark.conf.get("projeto_erp.catalogo", "estoque")

RAIZ = f"/Volumes/{CAT}/bronze/erp_raw/*/desafio_estoque"

TABELAS = {
    "res_partner": "cadastros",
    "res_users": "cadastros",
    "res_country_state": "cadastros",
    "product_category": "cadastros",
    "product_template": "cadastros",
    "product_product": "cadastros",
    "product_supplierinfo": "cadastros",
    "uom_uom": "cadastros",
    "purchase_order": "compras",
    "purchase_order_line": "compras",
    "stock_warehouse": "estoque",
    "stock_location": "estoque",
    "stock_picking_type": "estoque",
    "stock_warehouse_orderpoint": "estoque",
    "stock_quant": "estoque",
    "stock_move": "estoque",
    "sale_order": "vendas",
    "sale_order_line": "vendas",
    "account_move": "financeiro",
    "account_move_line": "financeiro",
    "account_payment_term": "financeiro",
}


def criar_bronze(tabela: str, modulo: str):
    @dp.table(
        name=f"{CAT}.bronze.{tabela}",
        comment=f"Dado bruto do ERP (Odoo): tabela {tabela}, como extraída. Contém dados pessoais; não consumir direto.",
        table_properties={"camada": "bronze", "dominio": modulo, "delta.feature.timestampNTZ": "supported"},
    )
    @dp.expect_or_fail("id_presente", "id IS NOT NULL")
    @dp.expect("schema_conforme", "_rescued_data IS NULL")
    def _bronze():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .option("cloudFiles.useStrictGlobber", "true")
            .option("pathGlobFilter", "*.parquet")
            .option("rescuedDataColumn", "_rescued_data")
            .schema(CONTRATOS[tabela])
            .load(f"{RAIZ}/{modulo}/{tabela}/")
            .select(
                "*",
                F.col("_metadata.file_path").alias("_arquivo_origem"),
                F.col("_metadata.file_modification_time").alias("_arquivo_modificado_em"),
                F.regexp_extract(F.col("_metadata.file_path"), r"extracao=([0-9-]+)", 1).alias("_extracao"),
                F.current_timestamp().alias("_ingerido_em"),
            )
            .filter(F.col("_arquivo_origem").rlike(f"/{modulo}/{tabela}/[^/]+\\.parquet$"))
        )


for tabela, modulo in TABELAS.items():
    criar_bronze(tabela, modulo)