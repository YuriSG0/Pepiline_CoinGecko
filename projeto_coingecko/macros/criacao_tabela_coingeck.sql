{% macro criacao_tabela_coingecko() %}

    {% set sql %}
        CREATE TABLE dbo.Tb_Coingecko_Markets (
            Sigla                            NVARCHAR(50)    NOT NULL,
            Nome                             NVARCHAR(150)   NOT NULL,
            PrecoUnitario                    DECIMAL(28, 10) NULL,
            CapitalizacaoMercado             BIGINT          NULL,
            PosicaoMoedaRankingGlobal        INT             NULL,
            VolumeTotal                      DECIMAL(28, 4)  NULL,
            MaiorPreconoDia                  DECIMAL(28, 10) NULL,
            MenorPreconoDia                  DECIMAL(28, 10) NULL,
            DiferencaPreconoDia              DECIMAL(28, 10) NULL,
            VariacaoPercentualnoDia          DECIMAL(18, 6)  NULL,
            QuantidadeMoedasCirculando       DECIMAL(28, 4)  NULL,
            MaiorPrecoHistorico              DECIMAL(28, 10) NULL,
            MenorPrecoHistorico              DECIMAL(28, 10) NULL,
            VariacaoPercentualUltimaHora     DECIMAL(18, 6)  NULL,
            VariacaoPercentualUltimaSemana   DECIMAL(18, 6)  NULL)
    {% endset %}

    {% do run_query(sql) %}
{% endmacro %}