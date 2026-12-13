{% test nome_vazio %}

    SELECT * FROM  {{model}} WHERE Sigla IS NULL OR Nome IS NULL
{% endteste %}