package Utils.InferenciaSchema.Mapeamento.Diretorio

import org.apache.spark.sql.SparkSession
// Defina o schema XML para as tags que você deseja extrair


object SchemaNFSe {
  def main(args: Array[String]): Unit = {
    // Criação da sessão Spark com suporte ao Hive
    val spark = SparkSession.builder.appName("ExtractInfNFSe").enableHiveSupport().getOrCreate()
    // Diretório dos arquivos Parquet
    // Carregar o DataFrame a partir do diretório Parquet, assumindo que o XML completo está em 'XML_DOCUMENTO_CLOB'
    val df = spark.read.format("xml").option("rowTag", "NFSe").load("/datalake/bronze/sources/dbms/dec/nfse/202612")
    // Agora você pode acessar infNFe

    df.printSchema()
  }
}

//SchemaNFSe.main(Array())
