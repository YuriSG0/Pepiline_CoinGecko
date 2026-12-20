SELECT * 
FROM  {{source('coingecko', 'Tb_coingecko_markets')}} 
WHERE Sigla IS NULL 
OR Nome IS NULL
