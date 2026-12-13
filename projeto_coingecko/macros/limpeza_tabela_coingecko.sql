{% macro limpeza_tabela() %}

    {% set sql %}
        Truncate table Financial.dbo.coingecko_markets
    {% endset %}

    {% do run_query(sql) %}
{% endmacro %}