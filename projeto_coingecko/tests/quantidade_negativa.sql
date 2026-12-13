{% test quantidade_negativa %}

    SELECT * FROM {{model}} WHERE QuantidadeMoedasCirculando < 0

{% endtest %}
