{% macro valida_tabela() %}
    {% set sql %}
        IF EXISTS(SELECT * FROM sys.tables where name like '%Tb_Coingecko_Markets%')
            BEGIN
                print 1
            END
        ELSE
            BEGIN
                print 0
            END
    {% endset %}

    {% do run_query(sql) %}
{% endmacro %}