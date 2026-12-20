SELECT * 
FROM {{source('coingecko', 'Tb_coingecko_markets')}} 
WHERE QuantidadeMoedasCirculando < 0

