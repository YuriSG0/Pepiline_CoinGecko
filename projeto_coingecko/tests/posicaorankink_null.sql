SELECT * 
FROM {{source('coingecko', 'Tb_coingecko_markets')}} 
WHERE PosicaoMoedaRankingGlobal IS NULL
OR PosicaoMoedaRankingGlobal <= 0
