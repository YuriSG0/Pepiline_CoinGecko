{% test posicaoranking_null()%}

    SELECT * FROM {{model}} WHERE PosicaoMoedaRankingGlobal IS NULL OR PosicaoMoedaRankingGlobal <= 0
{% endtest %}