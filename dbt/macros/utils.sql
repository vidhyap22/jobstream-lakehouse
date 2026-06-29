-- macros/strip_html.sql
-- Reusable macro to strip HTML tags from a column.
-- Used in staging to clean Greenhouse/Lever description HTML.

{% macro strip_html(column) %}
    regexp_replace(
        regexp_replace(COALESCE({{ column }}, ''), '<[^>]+>', ' ', 'g'),
        '\s+', ' ', 'g'
    )
{% endmacro %}


-- macros/days_since.sql
-- Returns integer days between a timestamp and now.

{% macro days_since(column) %}
    EXTRACT(DAY FROM NOW() - {{ column }})::int
{% endmacro %}
