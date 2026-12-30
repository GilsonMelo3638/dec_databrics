package Processors

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

object NFSeProcessor {

  def generateSelectedDF(parsedDF: DataFrame)(implicit spark: SparkSession): DataFrame = {
    import spark.implicits._

    parsedDF.select(
      // Metadados
      $"NSU",
      concat(
        substring($"DHPROC", 7, 4),
        substring($"DHPROC", 4, 2),
        substring($"DHPROC", 1, 2),
        substring($"DHPROC", 12, 2)
      ).as("DHPROC_FORMATADO"),
      $"DHEMI",
      $"CHAVE".as("chave"),

      // Raiz NFSe
      $"parsed.NFSe._versao".as("versao"),
      $"parsed.NFSe._xmlns".as("xmlns"),

      // infNFSe - campos simples
      $"parsed.NFSe.infNFSe._Id".as("id"),
      $"parsed.NFSe.infNFSe.ambGer".as("ambger"),
      $"parsed.NFSe.infNFSe.cLocIncid._VALUE".as("clocincid_value"),
      col("parsed.NFSe.infNFSe.cLocIncid.`_p3:nil`").as("clocincid_p3_nil"),
      col("parsed.NFSe.infNFSe.cLocIncid.`_xmlns:p3`").as("clocincid_xmlnsp3"),
      $"parsed.NFSe.infNFSe.cStat".as("cstat"),
      $"parsed.NFSe.infNFSe.dhProc".as("dhproc"),
      $"parsed.NFSe.infNFSe.nDFSe".as("ndfse"),
      $"parsed.NFSe.infNFSe.nNFSe".as("nnfse"),
      $"parsed.NFSe.infNFSe.procEmi".as("procemi"),
      $"parsed.NFSe.infNFSe.tpEmis".as("tpemis"),
      $"parsed.NFSe.infNFSe.verAplic".as("veraplic"),
      $"parsed.NFSe.infNFSe.verCalcIBSCBS".as("vercalcibscbs"),
      $"parsed.NFSe.infNFSe.xLocEmi".as("xlocemi"),
      $"parsed.NFSe.infNFSe.xLocIncid".as("xlocincid"),
      $"parsed.NFSe.infNFSe.xLocPrestacao".as("xlocprestacao"),
      $"parsed.NFSe.infNFSe.xNBS".as("xnbs"),
      $"parsed.NFSe.infNFSe.xOutInf".as("xoutinf"),
      $"parsed.NFSe.infNFSe.xTribMun".as("xtribmun"),
      $"parsed.NFSe.infNFSe.xTribNac".as("xtribnac"),

      // DPS
      $"parsed.NFSe.infNFSe.DPS._versao".as("dps_versao"),

      // DPS - infDPS
      $"parsed.NFSe.infNFSe.DPS.infDPS._Id".as("dps_id"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.cLocEmi".as("dps_clocemi"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.dCompet".as("dps_dcompet"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.dhEmi".as("dps_dhemi"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.finNFSe".as("dps_finnfse"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.indDest".as("dps_inddest"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.nDPS".as("dps_ndps"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serie".as("dps_serie"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.tpAmb".as("dps_tpamb"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.tpEmit".as("dps_tpemit"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.verAplic".as("dps_veraplic"),

      // DPS - IBSCBS - campos simples
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.cIndOp".as("ibscbs_cindop"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.finNFSe".as("ibscbs_finnfse"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.indDest".as("ibscbs_inddest"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.indFinal".as("ibscbs_indfinal"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.tpEnteGov".as("ibscbs_tpentegov"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.tpOper".as("ibscbs_tpoper"),

      // DPS - IBSCBS - dest
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.CNPJ".as("ibscbs_dest_cnpj"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.CPF".as("ibscbs_dest_cpf"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.cNaoNIF".as("ibscbs_dest_cnaonif"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.email".as("ibscbs_dest_email"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.fone".as("ibscbs_dest_fone"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.xNome".as("ibscbs_dest_xnome"),

      // DPS - IBSCBS - dest - endereço internacional
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.end.endExt.cEndPost".as("ibscbs_dest_endext_cendpost"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.end.endExt.cPais".as("ibscbs_dest_endext_cpais"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.end.endExt.xCidade".as("ibscbs_dest_endext_xcidade"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.end.endExt.xEstProvReg".as("ibscbs_dest_endext_xestprovreg"),

      // DPS - IBSCBS - dest - endereço nacional
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.end.endNac.CEP".as("ibscbs_dest_endnac_cep"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.end.endNac.cMun".as("ibscbs_dest_endnac_cmun"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.end.nro".as("ibscbs_dest_end_nro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.end.xBairro".as("ibscbs_dest_end_xbairro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.end.xCpl".as("ibscbs_dest_end_xcpl"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.dest.end.xLgr".as("ibscbs_dest_end_xlgr"),

      // DPS - IBSCBS - imovel
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.cCIB".as("ibscbs_imovel_ccib"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.cMun".as("ibscbs_imovel_cmun"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.inscImobFisc".as("ibscbs_imovel_inscimobfisc"),

      // DPS - IBSCBS - imovel - endereço
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.end.CEP".as("ibscbs_imovel_end_cep"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.end.nro".as("ibscbs_imovel_end_nro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.end.xBairro".as("ibscbs_imovel_end_xbairro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.end.xCpl".as("ibscbs_imovel_end_xcpl"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.end.xLgr".as("ibscbs_imovel_end_xlgr"),

      // DPS - IBSCBS - imovel - unidade imobiliária
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.gUnidImob.cCIB".as("ibscbs_imovel_gunidimob_ccib"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.gUnidImob.inscImobFisc".as("ibscbs_imovel_gunidimob_inscimobfisc"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.gUnidImob.end.CEP".as("ibscbs_imovel_gunidimob_end_cep"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.gUnidImob.end.nro".as("ibscbs_imovel_gunidimob_end_nro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.gUnidImob.end.xBairro".as("ibscbs_imovel_gunidimob_end_xbairro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.gUnidImob.end.xCpl".as("ibscbs_imovel_gunidimob_end_xcpl"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.imovel.gUnidImob.end.xLgr".as("ibscbs_imovel_gunidimob_end_xlgr"),

      // DPS - IBSCBS - valores - tributos
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.valores.trib.gIBSCBS.CST".as("ibscbs_trib_cst"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.valores.trib.gIBSCBS.cClassTrib".as("ibscbs_trib_cclasstrib"),

      // DPS - IBSCBS - valores - documentos (array mantido inteiro)
      $"parsed.NFSe.infNFSe.DPS.infDPS.IBSCBS.valores.gReeRepRes.documentos".as("ibscbs_documentos"),

      // DPS - dest
      $"parsed.NFSe.infNFSe.DPS.infDPS.dest.CNPJ".as("dest_cnpj"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.dest.CPF".as("dest_cpf"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.dest.email".as("dest_email"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.dest.fone".as("dest_fone"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.dest.xNome".as("dest_xnome"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.dest.end.endNac.CEP".as("dest_endnac_cep"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.dest.end.endNac.cMun".as("dest_endnac_cmun"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.dest.end.nro".as("dest_end_nro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.dest.end.xBairro".as("dest_end_xbairro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.dest.end.xCpl".as("dest_end_xcpl"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.dest.end.xLgr".as("dest_end_xlgr"),

      // DPS - intermediário
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.CNPJ".as("interm_cnpj"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.CPF".as("interm_cpf"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.IM".as("interm_im"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.NIF".as("interm_nif"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.cNaoNIF".as("interm_cnaonif"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.email".as("interm_email"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.fone".as("interm_fone"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.xNome".as("interm_xnome"),

      // DPS - intermediário - endereço internacional
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.end.endExt.cEndPost".as("interm_endext_cendpost"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.end.endExt.cPais".as("interm_endext_cpais"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.end.endExt.xCidade".as("interm_endext_xcidade"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.end.endExt.xEstProvReg".as("interm_endext_xestprovreg"),

      // DPS - intermediário - endereço nacional
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.end.endNac.CEP".as("interm_endnac_cep"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.end.endNac.cMun".as("interm_endnac_cmun"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.end.nro".as("interm_end_nro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.end.xBairro".as("interm_end_xbairro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.end.xCpl".as("interm_end_xcpl"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.interm.end.xLgr".as("interm_end_xlgr"),

      // DPS - prestador
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.CAEPF".as("prest_caepf"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.CNPJ".as("prest_cnpj"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.CPF".as("prest_cpf"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.IM".as("prest_im"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.email".as("prest_email"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.fone".as("prest_fone"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.xNome".as("prest_xnome"),

      // DPS - prestador - endereço
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.end.endNac.CEP".as("prest_endnac_cep"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.end.endNac.cMun".as("prest_endnac_cmun"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.end.nro".as("prest_end_nro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.end.xBairro".as("prest_end_xbairro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.end.xCpl".as("prest_end_xcpl"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.end.xLgr".as("prest_end_xlgr"),

      // DPS - prestador - regime tributário
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.regTrib.opSimpNac".as("prest_regtrib_opsimpnac"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.regTrib.regApTribSN".as("prest_regtrib_regaptribsn"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.prest.regTrib.regEspTrib".as("prest_regtrib_regesptrib"),

      // DPS - serviço - atividade de evento
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.cMun".as("atvevento_cmun"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.desc".as("atvevento_desc"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.dtFim".as("atvevento_dtfim"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.dtIni".as("atvevento_dtini"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.id".as("atvevento_id"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.idAtvEvt".as("atvevento_idatvevt"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.xNome".as("atvevento_xnome"),

      // DPS - serviço - atividade de evento - endereço
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.end.CEP".as("atvevento_end_cep"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.end.nro".as("atvevento_end_nro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.end.xBairro".as("atvevento_end_xbairro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.end.xCpl".as("atvevento_end_xcpl"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.end.xLgr".as("atvevento_end_xlgr"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.end.endExt.cEndPost".as("atvevento_endext_cendpost"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.end.endExt.xCidade".as("atvevento_endext_xcidade"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.atvEvento.end.endExt.xEstProvReg".as("atvevento_endext_xestprovreg"),

      // DPS - serviço - código do serviço
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.cServ.cIntContrib".as("cserv_cintcontrib"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.cServ.cNBS".as("cserv_cnbs"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.cServ.cTribMun".as("cserv_ctribmun"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.cServ.cTribNac".as("cserv_ctribnac"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.cServ.xDescServ".as("cserv_xdescserv"),

      // DPS - serviço - comércio exterior
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.comExt.mdPrestacao".as("comext_mdprestacao"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.comExt.mdic".as("comext_mdic"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.comExt.mecAFComexP".as("comext_mecafcomexp"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.comExt.mecAFComexT".as("comext_mecafcomext"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.comExt.movTempBens".as("comext_movtempbens"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.comExt.nDI".as("comext_ndi"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.comExt.nRE".as("comext_nre"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.comExt.tpMoeda".as("comext_tpmoeda"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.comExt.vServMoeda".as("comext_vservmoeda"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.comExt.vincPrest".as("comext_vincprest"),

      // DPS - serviço - informações complementares
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.infoCompl.docRef".as("infocompl_docref"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.infoCompl.idDocTec".as("infocompl_iddoctec"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.infoCompl.xInfComp".as("infocompl_xinfcomp"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.infoCompl.xPed".as("infocompl_xped"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.infoCompl.gItemPed.xItemPed".as("infocompl_xitemped"),

      // DPS - serviço - local da prestação
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.locPrest.cLocPrestacao".as("locprest_clocprestacao"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.locPrest.cPaisPrestacao".as("locprest_cpaisprestacao"),

      // DPS - serviço - obra
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.obra.cObra".as("obra_cobra"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.obra.inscImobFisc".as("obra_inscimobfisc"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.obra.end.CEP".as("obra_end_cep"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.obra.end.nro".as("obra_end_nro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.obra.end.xBairro".as("obra_end_xbairro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.obra.end.xCpl".as("obra_end_xcpl"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.serv.obra.end.xLgr".as("obra_end_xlgr"),

      // DPS - substituição
      $"parsed.NFSe.infNFSe.DPS.infDPS.subst.cMotivo".as("subst_cmotivo"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.subst.chSubstda".as("subst_chsubstda"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.subst.xMotivo".as("subst_xmotivo"),

      // DPS - tomador
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.CAEPF".as("toma_caepf"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.CNPJ".as("toma_cnpj"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.CPF".as("toma_cpf"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.IM".as("toma_im"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.NIF".as("toma_nif"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.cNaoNIF".as("toma_cnaonif"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.email".as("toma_email"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.fone".as("toma_fone"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.xNome".as("toma_xnome"),

      // DPS - tomador - endereço internacional
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.end.endExt.cEndPost".as("toma_endext_cendpost"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.end.endExt.cPais".as("toma_endext_cpais"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.end.endExt.xCidade".as("toma_endext_xcidade"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.end.endExt.xEstProvReg".as("toma_endext_xestprovreg"),

      // DPS - tomador - endereço nacional
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.end.endNac.CEP".as("toma_endnac_cep"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.end.endNac.cMun".as("toma_endnac_cmun"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.end.nro".as("toma_end_nro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.end.xBairro".as("toma_end_xbairro"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.end.xCpl".as("toma_end_xcpl"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.toma.end.xLgr".as("toma_end_xlgr"),

      // DPS - valores - tributos - totalização
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.totTrib.indTotTrib".as("dps_valores_tottrib_indtottrib"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.totTrib.pTotTrib.pTotTribEst".as("dps_valores_ptottrib_est"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.totTrib.pTotTrib.pTotTribFed".as("dps_valores_ptottrib_fed"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.totTrib.pTotTrib.pTotTribMun".as("dps_valores_ptottrib_mun"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.totTrib.pTotTribSN".as("dps_valores_ptottribsn"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.totTrib.vTotTrib.vTotTribEst".as("dps_valores_vtottrib_est"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.totTrib.vTotTrib.vTotTribFed".as("dps_valores_vtottrib_fed"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.totTrib.vTotTrib.vTotTribMun".as("dps_valores_vtottrib_mun"),

      // DPS - valores - tributos federais - PIS/COFINS
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribFed.piscofins.CST".as("dps_tribfed_piscofins_cst"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribFed.piscofins.pAliqCofins".as("dps_tribfed_piscofins_paliqcofins"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribFed.piscofins.pAliqPis".as("dps_tribfed_piscofins_paliqpis"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribFed.piscofins.tpRetPisCofins".as("dps_tribfed_piscofins_tpretpiscofins"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribFed.piscofins.vBCPisCofins".as("dps_tribfed_piscofins_vbcpiscofins"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribFed.piscofins.vCofins".as("dps_tribfed_piscofins_vcofins"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribFed.piscofins.vPis".as("dps_tribfed_piscofins_vpis"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribFed.vRetCP".as("dps_tribfed_vretcp"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribFed.vRetCSLL".as("dps_tribfed_vretcsll"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribFed.vRetIRRF".as("dps_tribfed_vretirrf"),

      // DPS - valores - tributos municipais
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribMun.BM.nBM".as("dps_tribmun_bm_nbm"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribMun.BM.pRedBCBM".as("dps_tribmun_bm_predbcbm"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribMun.BM.vRedBCBM".as("dps_tribmun_bm_vredbcbm"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribMun.cPaisResult".as("dps_tribmun_cpaisresult"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribMun.exigSusp.nProcesso".as("dps_tribmun_exigsusp_nprocesso"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribMun.exigSusp.tpSusp".as("dps_tribmun_exigsusp_tpsusp"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribMun.pAliq".as("dps_tribmun_paliq"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribMun.tpImunidade".as("dps_tribmun_tpimunidade"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribMun.tpRetISSQN".as("dps_tribmun_tpretissqn"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.trib.tribMun.tribISSQN".as("dps_tribmun_tribissqn"),

      // DPS - valores - ajuste da base de cálculo
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.vAjusteBC.pAjusteBCISSQN".as("dps_vajustebc_pajustebcissqn"),

      // DPS - valores - deduções e reduções
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.vDedRed.pDR".as("dps_vdedred_pdr"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.vDedRed.vDR".as("dps_vdedred_vdr"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.vDedRed.documentos.docDedRed".as("dps_vdedred_docdedred"),

      // DPS - valores - descontos
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.vDescCondIncond.vDescCond".as("dps_vdesccond"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.vDescCondIncond.vDescIncond".as("dps_vdescincond"),

      // DPS - valores - serviços prestados
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.vServPrest.vReceb".as("dps_vservprest_vreceb"),
      $"parsed.NFSe.infNFSe.DPS.infDPS.valores.vServPrest.vServ".as("dps_vservprest_vserv"),

      // IBSCBS - campos simples
      $"parsed.NFSe.infNFSe.IBSCBS.cLocalidadeIncid".as("ibscbs_clocalidadeincid"),
      $"parsed.NFSe.infNFSe.IBSCBS.pRedutor".as("ibscbs_predutor"),
      $"parsed.NFSe.infNFSe.IBSCBS.xLocalidadeIncid".as("ibscbs_xlocalidadeincid"),

      // IBSCBS - totalização - CBS
      $"parsed.NFSe.infNFSe.IBSCBS.totCIBS.gCBS.vCBS".as("gcbs_vcbs"),

      // IBSCBS - totalização - IBS
      $"parsed.NFSe.infNFSe.IBSCBS.totCIBS.gIBS.gIBSMunTot.vIBSMun".as("gibs_gibsmun_vibsmun"),
      $"parsed.NFSe.infNFSe.IBSCBS.totCIBS.gIBS.gIBSUFTot.vIBSUF".as("gibs_gibsuf_vibsuf"),
      $"parsed.NFSe.infNFSe.IBSCBS.totCIBS.gIBS.vIBSTot".as("gibs_vibstot"),

      // IBSCBS - totalização - compra governamental
      $"parsed.NFSe.infNFSe.IBSCBS.totCIBS.gTribCompraGov.pCBS".as("gtribcompragov_pcbs"),
      $"parsed.NFSe.infNFSe.IBSCBS.totCIBS.gTribCompraGov.pIBSMun".as("gtribcompragov_pibsmun"),
      $"parsed.NFSe.infNFSe.IBSCBS.totCIBS.gTribCompraGov.pIBSUF".as("gtribcompragov_pibsuf"),
      $"parsed.NFSe.infNFSe.IBSCBS.totCIBS.gTribCompraGov.vCBS".as("gtribcompragov_vcbs"),
      $"parsed.NFSe.infNFSe.IBSCBS.totCIBS.gTribCompraGov.vIBSMun".as("gtribcompragov_vibsmun"),
      $"parsed.NFSe.infNFSe.IBSCBS.totCIBS.gTribCompraGov.vIBSUF".as("gtribcompragov_vibsuf"),
      $"parsed.NFSe.infNFSe.IBSCBS.totCIBS.vTotNF".as("ibscbs_vtotnf"),

      // IBSCBS - valores - federal
      $"parsed.NFSe.infNFSe.IBSCBS.valores.fed.pAliqEfetCBS".as("ibscbs_fed_paliqefetcbs"),
      $"parsed.NFSe.infNFSe.IBSCBS.valores.fed.pCBS".as("ibscbs_fed_pcbs"),
      $"parsed.NFSe.infNFSe.IBSCBS.valores.fed.pRedAliqCBS".as("ibscbs_fed_predaliqcbs"),

      // IBSCBS - valores - municipal
      $"parsed.NFSe.infNFSe.IBSCBS.valores.mun.pAliqEfetMun".as("ibscbs_mun_paliqefetmun"),
      $"parsed.NFSe.infNFSe.IBSCBS.valores.mun.pIBSMun".as("ibscbs_mun_pibsmun"),
      $"parsed.NFSe.infNFSe.IBSCBS.valores.mun.pRedAliqMun".as("ibscbs_mun_predaliqmun"),

      // IBSCBS - valores - estadual
      $"parsed.NFSe.infNFSe.IBSCBS.valores.uf.pAliqEfetUF".as("ibscbs_uf_paliqefetuf"),
      $"parsed.NFSe.infNFSe.IBSCBS.valores.uf.pIBSUF".as("ibscbs_uf_pibsuf"),
      $"parsed.NFSe.infNFSe.IBSCBS.valores.uf.pRedAliqUF".as("ibscbs_uf_predaliquf"),

      // IBSCBS - valores gerais
      $"parsed.NFSe.infNFSe.IBSCBS.valores.vBC".as("ibscbs_vbc"),
      $"parsed.NFSe.infNFSe.IBSCBS.valores.vCalcReeRepRes".as("ibscbs_vcalcreerepres"),

      // Emitente
      $"parsed.NFSe.infNFSe.emit.CNPJ".as("emit_cnpj"),
      $"parsed.NFSe.infNFSe.emit.CPF".as("emit_cpf"),
      $"parsed.NFSe.infNFSe.emit.IM".as("emit_im"),
      $"parsed.NFSe.infNFSe.emit.email".as("emit_email"),
      $"parsed.NFSe.infNFSe.emit.fone".as("emit_fone"),
      $"parsed.NFSe.infNFSe.emit.xFant".as("emit_xfant"),
      $"parsed.NFSe.infNFSe.emit.xNome".as("emit_xnome"),

      // Emitente - endereço
      $"parsed.NFSe.infNFSe.emit.enderNac.CEP".as("emit_endernac_cep"),
      $"parsed.NFSe.infNFSe.emit.enderNac.UF".as("emit_endernac_uf"),
      $"parsed.NFSe.infNFSe.emit.enderNac.cMun".as("emit_endernac_cmun"),
      $"parsed.NFSe.infNFSe.emit.enderNac.nro".as("emit_endernac_nro"),
      $"parsed.NFSe.infNFSe.emit.enderNac.xBairro".as("emit_endernac_xbairro"),
      $"parsed.NFSe.infNFSe.emit.enderNac.xCpl".as("emit_endernac_xcpl"),
      $"parsed.NFSe.infNFSe.emit.enderNac.xLgr".as("emit_endernac_xlgr"),

      // Representante do emitente
      $"parsed.NFSe.infNFSe.emitRepres.CNPJ".as("emitrepres_cnpj"),
      $"parsed.NFSe.infNFSe.emitRepres.CPF".as("emitrepres_cpf"),
      $"parsed.NFSe.infNFSe.emitRepres.indRepresentacao".as("emitrepres_indrepresentacao"),

      // Valores da NFSe
      $"parsed.NFSe.infNFSe.valores.pAliqAplic".as("valores_paliqaplic"),
      $"parsed.NFSe.infNFSe.valores.tpBM".as("valores_tpbm"),
      $"parsed.NFSe.infNFSe.valores.vBC".as("valores_vbc"),
      $"parsed.NFSe.infNFSe.valores.vCalcAjusteBCISSQN".as("valores_vcalcajustebcissqn"),
      $"parsed.NFSe.infNFSe.valores.vCalcBM".as("valores_vcalcbm"),
      $"parsed.NFSe.infNFSe.valores.vCalcDR".as("valores_vcalcdr"),
      $"parsed.NFSe.infNFSe.valores.vISSQN".as("valores_vissqn"),
      $"parsed.NFSe.infNFSe.valores.vLiq".as("valores_vliq"),
      $"parsed.NFSe.infNFSe.valores.vTotalRet".as("valores_vtotalret"),
      $"parsed.NFSe.infNFSe.valores.xOutInf".as("valores_xoutinf")
    )
  }
}