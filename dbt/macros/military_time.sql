{% macro normalize_meeting_start_time(start_time, end_time) -%}

    {% set start_hour = "split_part(" ~ start_time ~ ", ':', 1)::int" %}
    {% set end_hour = "split_part(" ~ end_time ~ ", ':', 1)::int" %}

    case
        when {{ start_time }} is null then null

        else concat(
            lpad(
                cast(
                    case
                        /*
                         * Hours 1-5 normally represent afternoon,
                         * unless the end hour is 6-11, suggesting
                         * an early-morning interval.
                         */
                        when {{ start_hour }} between 1 and 5
                            and {{ end_hour }} between 6 and 11
                        then {{ start_hour }}

                        when {{ start_hour }} between 1 and 5
                        then {{ start_hour }} + 12

                        else {{ start_hour }}
                    end
                    as string
                ),
                2,
                '0'
            ),
            ':',
            lpad(split_part({{ start_time }}, ':', 2), 2, '0'),
            ':',
            lpad(
                coalesce(
                    nullif(split_part({{ start_time }}, ':', 3), ''),
                    '00'
                ),
                2,
                '0'
            )
        )
    end

{%- endmacro %}

{% macro normalize_meeting_end_time(start_time, end_time) -%}

    {% set start_hour = "split_part(" ~ start_time ~ ", ':', 1)::int" %}
    {% set end_hour = "split_part(" ~ end_time ~ ", ':', 1)::int" %}

    case
        when {{ end_time }} is null then null

        else concat(
            lpad(
                cast(
                    case
                        /*
                         * Hours 1-5 represent afternoon unless
                         * the start is also 1-5 and the end
                         * indicates a morning interval.
                         *
                         * Examples:
                         * 11:00-1:00 -> 11:00-13:00
                         * 12:30-2:00 -> 12:30-14:00
                         * 1:00-2:00  -> 13:00-14:00
                         */
                        when {{ end_hour }} between 1 and 5
                        then {{ end_hour }} + 12

                        else {{ end_hour }}
                    end
                    as string
                ),
                2,
                '0'
            ),
            ':',
            lpad(split_part({{ end_time }}, ':', 2), 2, '0'),
            ':',
            lpad(
                coalesce(
                    nullif(split_part({{ end_time }}, ':', 3), ''),
                    '00'
                ),
                2,
                '0'
            )
        )
    end

{%- endmacro %}