{#
    dbt never drops a deleted model's relation. In the shared PostgreSQL catalog it would outlive
    its Parquet files, which are pruned with the old build. Drops every relation in the project's
    model schemas that no current model owns; skipped if anything in the run failed.
#}
{% macro drop_removed_relations(results) %}
    {%- if execute and flags.WHICH in ('build', 'run') -%}
        {%- set bad = ['error', 'fail', 'skipped'] -%}
        {%- set failed = results | selectattr('status', 'in', bad) | list -%}
        {%- if not failed -%}
            {%- set owned = {} -%}
            {%- for node in graph.nodes.values()
                if node.resource_type == 'model' and node.package_name == project_name -%}
                {%- do owned.setdefault((node.database, node.schema), []).append(node.alias) -%}
            {%- endfor -%}
            {%- for (database, schema), names in owned.items() -%}
                {%- set schema_relation = api.Relation.create(database=database, schema=schema) -%}
                {%- for row in list_relations_without_caching(schema_relation)
                    if row['name'] not in names -%}
                    {%- set relation = api.Relation.create(
                        database=database,
                        schema=schema,
                        identifier=row['name'],
                        type=row['type']
                    ) -%}
                    {%- do log('Dropping relation with no model: ' ~ relation, info=true) -%}
                    {%- do adapter.drop_relation(relation) -%}
                {%- endfor -%}
            {%- endfor -%}
        {%- endif -%}
    {%- endif -%}
{% endmacro %}
