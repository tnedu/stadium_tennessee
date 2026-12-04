{% macro databricks__json_array_agg(
    expression,
    window,
    order_by,
    is_terminal
) -%}

    {#-
        The existing macro contract allows DISTINCT to be supplied as
        part of expression, for example:

            expression='distinct participation_code'

        DISTINCT belongs to the aggregate operation, however, and cannot
        be embedded inside the value of the temporary struct used to
        support ordered aggregation.

        Strip it from the expression and apply deduplication explicitly.
    -#}

    {%- set expression = expression | trim -%}

    {%- if expression | lower | truncate(9, true, '') == 'distinct ' -%}
        {%- set is_distinct = true -%}
        {%- set value_expression = expression[9:] | trim -%}
    {%- else -%}
        {%- set is_distinct = false -%}
        {%- set value_expression = expression -%}
    {%- endif -%}


    {%- if is_terminal -%}
    parse_json(to_json(
    {%- endif -%}


    {%- if order_by is not none -%}

        {%- if is_distinct -%}

    transform(
        array_sort(
            array_distinct(
                array_agg(
                    named_struct(
                        '__sort_key',
                        struct({{ order_by }}),
                        '__value',
                        {{ value_expression }}
                    )
                )
                {{ window }}
            )
        ),
        x -> x.__value
    )

        {%- else -%}

    transform(
        array_sort(
            array_agg(
                named_struct(
                    '__sort_key',
                    struct({{ order_by }}),
                    '__value',
                    {{ value_expression }}
                )
            )
            {{ window }}
        ),
        x -> x.__value
    )

        {%- endif -%}


    {%- else -%}

        {%- if is_distinct -%}

    array_agg(
        distinct {{ value_expression }}
    )
    {{ window }}

        {%- else -%}

    array_agg(
        {{ value_expression }}
    )
    {{ window }}

        {%- endif -%}

    {%- endif -%}


    {%- if is_terminal -%}
    ))
    {%- endif -%}

{%- endmacro %}