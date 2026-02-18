{#

# INTEGRATION TEST FRAMEWORK

Designed for PR impact assessment on dbt-Spark / Delta Lake.

Usage (in a dbt run-operation or analysis):
{{ integration_test(
schemas=[‘raw_vault’, ‘business_vault’, ‘serving’],
base_prefix=‘main’,
target_prefix=‘feature’
) }}

Design principles:

- Cascading funnel: cheapest checks first, only drill into what changed
- No PK required: fully generic, works on any table
- Delta-friendly: COUNT(*) is metadata-only on Delta
- Single-pass profiling: one SELECT per table for column stats
- Output: markdown-ready for PR comment

Funnel stages:
L0  SHOW TABLES          ~0 cost     → added / deleted / common
L1  DESCRIBE TABLE        ~0 cost     → schema fingerprint
L2  xxhash64 sum          1 scan      → fast whole-table identity check
(order-independent, catches any value change)
L3  Column profile        same scan   → null%, distinct count, uniqueness ratio,
row count, per-column xxhash64 checksum
(only tables where L2 hash differs OR schema changed OR full_scan=true)

approx_count_distinct change severity:

- Skipped for low-cardinality columns (< 100 distinct) where approx error dominates
- WARNING  : 5–20% relative change OR uniqueness ratio shift > 0.05
- ERROR    : > 20% relative change OR uniqueness ratio shift > 0.15
  (fan-out in Data Vault hubs/links typically shows as ratio collapse)

#}

{# ———————————————————————–
ENTRYPOINT
———————————————————————– #}
{% macro integration_test(schemas, base_prefix=‘main’, target_prefix=‘feature’, full_scan=false, result_table=‘integration_test_results’) %}

{% set ns = namespace(
report_lines       = [],
total_added        = 0,
total_deleted      = 0,
total_schema_changed = 0,
total_data_changed = 0,
total_unchanged    = 0,
has_breaking       = false
) %}

{% set create_q %}
CREATE TABLE IF NOT EXISTS dq.{{ result_table }} (
run_timestamp         TIMESTAMP,
base_prefix           STRING,
target_prefix         STRING,
schemas_tested        STRING,
verdict               STRING,
models_added          INT,
models_deleted        INT,
models_schema_changed INT,
models_data_changed   INT,
models_unchanged      INT,
report_markdown       STRING
) USING DELTA
{% endset %}
{% do run_query(create_q) %}

{% do ns.report_lines.append(’# Integration Test Report’) %}
{% do ns.report_lines.append(’`' ~ base_prefix ~ '` → `' ~ target_prefix ~ '`’) %}
{% do ns.report_lines.append(’’) %}

{% for schema in schemas %}
{% do log(’▶ Starting schema ’ ~ schema, info=true) %}

```
{% set base_schema   = base_prefix   ~ '_' ~ schema %}
{% set target_schema = target_prefix ~ '_' ~ schema %}

{% do ns.report_lines.append('---') %}
{% do ns.report_lines.append('## ' ~ schema) %}
{% do ns.report_lines.append('') %}

{# ---- L0: Model inventory ---- #}
{% set inv = _it_get_inventory(base_schema, target_schema) %}

{% set ns.total_added   = ns.total_added   + (inv.target_only | length) %}
{% set ns.total_deleted = ns.total_deleted + (inv.base_only   | length) %}

{% if inv.target_only | length > 0 %}
    {% do ns.report_lines.append('### ➕ Added models (' ~ (inv.target_only | length) ~ ')') %}
    {% for m in inv.target_only %}
        {% do ns.report_lines.append('- `' ~ m ~ '`') %}
    {% endfor %}
    {% do ns.report_lines.append('') %}
{% endif %}

{% if inv.base_only | length > 0 %}
    {% set ns.has_breaking = true %}
    {% do ns.report_lines.append('### ⛔ Deleted models (' ~ (inv.base_only | length) ~ ')') %}
    {% for m in inv.base_only %}
        {% do ns.report_lines.append('- `' ~ m ~ '`') %}
    {% endfor %}
    {% do ns.report_lines.append('') %}
{% endif %}

{% if inv.common | length == 0 %}
    {% do ns.report_lines.append('_No common models to compare._') %}
    {% do ns.report_lines.append('') %}
{% else %}

    {# ---- L1: Schema diff ---- #}
    {% set schema_result = _it_schema_diff_batch(base_schema, target_schema, inv.common) %}

    {% if schema_result.changed | length > 0 %}
        {% set ns.total_schema_changed = ns.total_schema_changed + (schema_result.changed | length) %}
        {% do ns.report_lines.append('### 🔧 Schema changes (' ~ (schema_result.changed | length) ~ ' models)') %}
        {% do ns.report_lines.append('') %}
        {% do ns.report_lines.append('| Model | Change | Column | Detail |') %}
        {% do ns.report_lines.append('|-------|--------|--------|--------|') %}
        {% for item in schema_result.details %}
            {% if item.change_type == 'DROPPED' %}
                {% set ns.has_breaking = true %}
            {% endif %}
            {% do ns.report_lines.append(
                '| `' ~ item.model ~ '` | ' ~ item.change_type ~ ' | `' ~ item.column ~ '` | ' ~ item.detail ~ ' |'
            ) %}
        {% endfor %}
        {% do ns.report_lines.append('') %}
    {% endif %}

    {# ---- L2: Fast hash fingerprint ---- #}
    {% set hash_result = _it_hash_batch(base_schema, target_schema, inv.common) %}

    {# Decide which models need deep profiling #}
    {% if full_scan %}
        {% set models_to_profile = inv.common %}
    {% else %}
        {% set models_to_profile = (hash_result.changed + schema_result.changed) | unique | list %}
    {% endif %}

    {% set likely_unchanged = inv.common
        | reject('in', hash_result.changed)
        | reject('in', schema_result.changed)
        | list %}

    {# ---- L3: Column profiling ---- #}
    {% set profile_result = namespace(changed=[], details=[], unchanged=[], row_count_details=[]) %}
    {% if models_to_profile | length > 0 %}
        {% set profile_result = _it_profile_diff(base_schema, target_schema, models_to_profile, schema_result) %}
    {% endif %}

    {% set truly_unchanged = likely_unchanged + profile_result.unchanged %}
    {% set ns.total_unchanged    = ns.total_unchanged    + (truly_unchanged        | length) %}
    {% set ns.total_data_changed = ns.total_data_changed + (profile_result.changed | length) %}

    {# ---- Row count table ---- #}
    {% if profile_result.row_count_details | length > 0 %}
        {% do ns.report_lines.append('### 📊 Row count changes (' ~ (profile_result.row_count_details | length) ~ ' models)') %}
        {% do ns.report_lines.append('') %}
        {% do ns.report_lines.append('| Model | Base | Target | Delta | Δ% |') %}
        {% do ns.report_lines.append('|-------|------|--------|-------|----|') %}
        {% for item in profile_result.row_count_details %}
            {% do ns.report_lines.append(
                '| `' ~ item.model ~ '` | ' ~ item.base_count ~ ' | ' ~ item.target_count
                ~ ' | ' ~ item.delta ~ ' | ' ~ item.pct ~ '% |'
            ) %}
        {% endfor %}
        {% do ns.report_lines.append('') %}
    {% endif %}

    {# ---- Profile diff table ---- #}
    {% if profile_result.details | length > 0 %}
        {% do ns.report_lines.append('### 🔬 Column-level changes') %}
        {% do ns.report_lines.append('') %}
        {% do ns.report_lines.append('| Model | Column | Metric | Severity | Base | Target | Δ |') %}
        {% do ns.report_lines.append('|-------|--------|--------|----------|------|--------|----|') %}
        {% for item in profile_result.details %}
            {% set sev = item.severity if item.severity is defined else '' %}
            {% do ns.report_lines.append(
                '| `' ~ item.model ~ '` | `' ~ item.column ~ '` | '
                ~ item.metric ~ ' | ' ~ sev ~ ' | '
                ~ item.base_val ~ ' | ' ~ item.target_val ~ ' | ' ~ item.delta ~ ' |'
            ) %}
        {% endfor %}
        {% do ns.report_lines.append('') %}
    {% endif %}

    {# ---- Unchanged summary ---- #}
    {% if truly_unchanged | length > 0 %}
        {% do ns.report_lines.append(
            '✅ **' ~ (truly_unchanged | length) ~ ' models unchanged** (identical row count'
            ~ (', schema, and column profile' if models_to_profile | length > 0 else ' and schema')
            ~ ')'
        ) %}
        {% do ns.report_lines.append('') %}
    {% endif %}

{% endif %}
```

{% endfor %}

{# –– Verdict –– #}
{% do ns.report_lines.append(’—’) %}
{% do ns.report_lines.append(’## Verdict’) %}
{% set ts = modules.datetime.datetime.now().strftime(’%Y-%m-%d %H:%M:%S’) %}
{% do ns.report_lines.append(‘🕒 Test run at: ’ ~ ts) %}
{% do ns.report_lines.append(’’) %}
{% do ns.report_lines.append(’| Added | Deleted | Schema Δ | Data Δ | Unchanged |’) %}
{% do ns.report_lines.append(’|—––|———|–––––|––––|———–|’) %}
{% do ns.report_lines.append(
‘| ’ ~ ns.total_added ~ ’ | ’ ~ ns.total_deleted ~ ’ | ’
~ ns.total_schema_changed ~ ’ | ’ ~ ns.total_data_changed ~ ’ | ’
~ ns.total_unchanged ~ ’ |’
) %}
{% do ns.report_lines.append(’’) %}

{% set verdict = ‘NO_IMPACT’ %}
{% if ns.has_breaking %}
{% set verdict = ‘BREAKING_CHANGES’ %}
{% do ns.report_lines.append(’> ⛔ **BREAKING CHANGES** — deleted models or dropped columns detected. Review required before merge.’) %}
{% elif ns.total_schema_changed > 0 or ns.total_data_changed > 0 %}
{% set verdict = ‘CHANGES_DETECTED’ %}
{% do ns.report_lines.append(’> ⚠️ **CHANGES DETECTED** — review the diffs above before merge.’) %}
{% elif ns.total_added > 0 %}
{% set verdict = ‘ADDITIVE_ONLY’ %}
{% do ns.report_lines.append(’> ✅ **ADDITIVE ONLY** — new models added, no existing models affected. Safe to merge.’) %}
{% else %}
{% do ns.report_lines.append(’> ✅ **NO IMPACT** — all existing models identical. Safe to merge.’) %}
{% endif %}

{% set report_md = ns.report_lines | join(’\n’) %}

{% set insert_q %}
INSERT INTO dq.{{ result_table }} VALUES (
current_timestamp(),
‘{{ base_prefix }}’,
‘{{ target_prefix }}’,
‘{{ schemas | join(”,”) }}’,
‘{{ verdict }}’,
{{ ns.total_added }},
{{ ns.total_deleted }},
{{ ns.total_schema_changed }},
{{ ns.total_data_changed }},
{{ ns.total_unchanged }},
‘{{ report_md | replace(”’”, “\’”) }}’
)
{% endset %}
{% do run_query(insert_q) %}

{% for line in ns.report_lines %}
{{ log(line, info=true) }}
{% endfor %}
{{ log(‘📋 Saved to dq.’ ~ result_table, info=true) }}

{% endmacro %}

{# ———————————————————————–
L0: MODEL INVENTORY
Cost: 2x SHOW TABLES (~0)
———————————————————————– #}
{% macro _it_get_inventory(base_schema, target_schema) %}

```
{% set base_tables   = run_query('SHOW TABLES IN ' ~ base_schema).columns['tableName'].values()   | list %}
{% set target_tables = run_query('SHOW TABLES IN ' ~ target_schema).columns['tableName'].values() | list %}

{% do return({
    'base_only':   base_tables   | reject('in', target_tables) | list,
    'target_only': target_tables | reject('in', base_tables)   | list,
    'common':      base_tables   | select('in', target_tables) | list
}) %}
```

{% endmacro %}

{# ———————————————————————–
L1: SCHEMA DIFF
Cost: 2x DESCRIBE per model (~0)
Returns column-level add / drop / type-change details.
Also returns col_map so L3 can reuse it without re-fetching.
———————————————————————– #}
{% macro _it_schema_diff_batch(base_schema, target_schema, models) %}

```
{% set changed = [] %}
{% set details = [] %}
{% set col_maps = {} %}   {# model -> {col: dtype} for base, reused in L3 #}

{% for model in models %}

    {% set base_cols   = {} %}
    {% set target_cols = {} %}

    {% for row in run_query('DESCRIBE TABLE ' ~ base_schema   ~ '.' ~ model) %}
        {% if row['col_name'] and not row['col_name'].startswith('#') %}
            {% do base_cols.update({row['col_name']: row['data_type']}) %}
        {% endif %}
    {% endfor %}

    {% for row in run_query('DESCRIBE TABLE ' ~ target_schema ~ '.' ~ model) %}
        {% if row['col_name'] and not row['col_name'].startswith('#') %}
            {% do target_cols.update({row['col_name']: row['data_type']}) %}
        {% endif %}
    {% endfor %}

    {% do col_maps.update({model: {'base': base_cols, 'target': target_cols}}) %}

    {% set model_changed = namespace(val=false) %}

    {% for col, dtype in target_cols.items() %}
        {% if col not in base_cols %}
            {% set model_changed.val = true %}
            {% do details.append({'model': model, 'change_type': 'ADDED',   'column': col, 'detail': dtype}) %}
        {% elif base_cols[col] != dtype %}
            {% set model_changed.val = true %}
            {% do details.append({'model': model, 'change_type': 'TYPE Δ',  'column': col, 'detail': base_cols[col] ~ ' → ' ~ dtype}) %}
        {% endif %}
    {% endfor %}

    {% for col in base_cols if col not in target_cols %}
        {% set model_changed.val = true %}
        {% do details.append({'model': model, 'change_type': 'DROPPED', 'column': col, 'detail': base_cols[col]}) %}
    {% endfor %}

    {% if model_changed.val %}
        {% do changed.append(model) %}
    {% endif %}

{% endfor %}

{% do return({'changed': changed, 'details': details, 'col_maps': col_maps}) %}
```

{% endmacro %}

{# ———————————————————————–
L2: FAST HASH FINGERPRINT
Cost: 1 scan per table side, batched into a single UNION ALL + pivot.

SUM(xxhash64(*)) — vectorized, order-independent whole-row hash.
Identical sum → tables are content-identical → skip L3 entirely.
Any mismatch (values, duplication, NULLs) → proceed to L3.
———————————————————————– #}
{% macro _it_hash_batch(base_schema, target_schema, models) %}

```
{% if models | length == 0 %}
    {% do return({'changed': []}) %}
{% endif %}

{% set unions = [] %}
{% for model in models %}
    {% do unions.append(
        "SELECT '" ~ model ~ "' AS model, 'base'   AS side, SUM(xxhash64(*)) AS hash_sum FROM " ~ base_schema   ~ "." ~ model
        ~ " UNION ALL "
        ~ "SELECT '" ~ model ~ "' AS model, 'target' AS side, SUM(xxhash64(*)) AS hash_sum FROM " ~ target_schema ~ "." ~ model
    ) %}
{% endfor %}

{% set batch_query %}
    SELECT
        model,
        MAX(CASE WHEN side = 'base'   THEN hash_sum END) AS base_hash,
        MAX(CASE WHEN side = 'target' THEN hash_sum END) AS target_hash
    FROM ( {{ unions | join(' UNION ALL ') }} ) t
    GROUP BY model
{% endset %}

{% set changed = [] %}
{% for row in run_query(batch_query) %}
    {% if row['base_hash'] != row['target_hash'] %}
        {% do changed.append(row['model']) %}
        {% do log('L2 hash mismatch: ' ~ row['model'], info=true) %}
    {% endif %}
{% endfor %}

{% do return({'changed': changed}) %}
```

{% endmacro %}

{# ———————————————————————–
L3: COLUMN PROFILE DIFF
Cost: 1 full scan per table side.
Only runs on models flagged by L2 or L1, or all if full_scan=true.

Reuses col_maps from L1 to avoid redundant DESCRIBE calls.

Per column (single SELECT pass):

- COUNT(*)                    row count (free, table-level)
- null_count                  → data quality shifts
- approx_count_distinct       → cardinality signal (with floor + tiered severity)
- uniqueness_ratio            → fan-out / dedup detection (distinct / row_count)
- SUM(xxhash64(CAST AS STRING)) → value-level changes per column

approx_distinct severity (only when b_dist >= 100):
WARNING : 5–20% change  OR ratio shift 0.05–0.15
ERROR   : >20% change   OR ratio shift > 0.15
———————————————————————– #}
{% macro _it_profile_diff(base_schema, target_schema, models, schema_result) %}

```
{% set changed          = [] %}
{% set unchanged        = [] %}
{% set details          = [] %}
{% set row_count_details = [] %}

{% for model in models %}

    {# Reuse col lists from L1 col_maps to avoid re-fetching DESCRIBE #}
    {% set col_map = schema_result.col_maps[model] %}
    {% set base_col_names   = col_map.base.keys()   | list %}
    {% set target_col_names = col_map.target.keys() | list %}
    {% set common_cols      = base_col_names | select('in', target_col_names) | list %}

    {% if common_cols | length == 0 %}
        {% do changed.append(model) %}
    {% else %}

        {% set exprs = ['COUNT(*) AS __row_count'] %}
        {% for col in common_cols %}
            {% set c = '`' ~ col ~ '`' %}
            {% do exprs.append("SUM(CASE WHEN " ~ c ~ " IS NULL THEN 1 ELSE 0 END)      AS `" ~ col ~ "__nulls`") %}
            {% do exprs.append("APPROX_COUNT_DISTINCT(" ~ c ~ ")                         AS `" ~ col ~ "__approx_distinct`") %}
            {% do exprs.append("SUM(xxhash64(CAST(" ~ c ~ " AS STRING)))                 AS `" ~ col ~ "__checksum`") %}
        {% endfor %}

        {% set profile_select = exprs | join(', ') %}

        {% set bp = run_query('SELECT ' ~ profile_select ~ ' FROM ' ~ base_schema   ~ '.' ~ model) %}
        {% set tp = run_query('SELECT ' ~ profile_select ~ ' FROM ' ~ target_schema ~ '.' ~ model) %}

        {% set model_changed = namespace(val=false) %}

        {# --- Row count --- #}
        {% set b_rows    = bp.columns['__row_count'].values()[0] | int %}
        {% set t_rows    = tp.columns['__row_count'].values()[0] | int %}
        {% set row_delta = t_rows - b_rows %}
        {% if row_delta != 0 %}
            {% set model_changed.val = true %}
            {% set row_pct = ((row_delta / b_rows * 100) | round(1)) if b_rows > 0 else 'N/A' %}
            {% do row_count_details.append({
                'model': model, 'base_count': b_rows, 'target_count': t_rows,
                'delta': row_delta, 'pct': row_pct
            }) %}
        {% endif %}

        {% for col in common_cols %}

            {# --- Null count --- #}
            {% set b_nulls = bp.columns[col ~ '__nulls'].values()[0] | int %}
            {% set t_nulls = tp.columns[col ~ '__nulls'].values()[0] | int %}
            {% if b_nulls != t_nulls %}
                {% set model_changed.val = true %}
                {% do details.append({
                    'model': model, 'column': col, 'metric': 'null_count', 'severity': 'ERROR',
                    'base_val': b_nulls, 'target_val': t_nulls, 'delta': t_nulls - b_nulls
                }) %}
            {% endif %}

            {# --- Approx distinct + uniqueness ratio --- #}
            {% set b_dist = bp.columns[col ~ '__approx_distinct'].values()[0] | int %}
            {% set t_dist = tp.columns[col ~ '__approx_distinct'].values()[0] | int %}

            {# Only meaningful signal when cardinality is high enough to exceed approx error #}
            {% if b_dist >= 100 %}
                {% set dist_delta = t_dist - b_dist %}
                {% set dist_pct   = ((dist_delta / b_dist * 100) | round(1)) if b_dist > 0 else 0 %}

                {# Uniqueness ratio: distinct / row_count — collapses on fan-out, rises on dedup #}
                {% set b_ratio = (b_dist / b_rows) | round(4) if b_rows > 0 else 0 %}
                {% set t_ratio = (t_dist / t_rows) | round(4) if t_rows > 0 else 0 %}
                {% set ratio_shift = ((t_ratio - b_ratio) | abs) | round(4) %}

                {% if (dist_pct | abs) > 20 or ratio_shift > 0.15 %}
                    {% set model_changed.val = true %}
                    {% do details.append({
                        'model': model, 'column': col, 'metric': 'approx_distinct', 'severity': 'ERROR',
                        'base_val':  b_dist ~ ' (ratio: ' ~ b_ratio ~ ')',
                        'target_val': t_dist ~ ' (ratio: ' ~ t_ratio ~ ')',
                        'delta': dist_delta ~ ' (' ~ dist_pct ~ '%) | ratio_shift: ' ~ ratio_shift
                    }) %}
                {% elif (dist_pct | abs) > 5 or ratio_shift > 0.05 %}
                    {% set model_changed.val = true %}
                    {% do details.append({
                        'model': model, 'column': col, 'metric': 'approx_distinct', 'severity': 'WARNING',
                        'base_val':  b_dist ~ ' (ratio: ' ~ b_ratio ~ ')',
                        'target_val': t_dist ~ ' (ratio: ' ~ t_ratio ~ ')',
                        'delta': dist_delta ~ ' (' ~ dist_pct ~ '%) | ratio_shift: ' ~ ratio_shift
                    }) %}
                {% endif %}
            {% endif %}

            {# --- Per-column checksum — only report if not already flagged above --- #}
            {% set b_cksum = bp.columns[col ~ '__checksum'].values()[0] %}
            {% set t_cksum = tp.columns[col ~ '__checksum'].values()[0] %}
            {% if b_cksum != t_cksum and b_nulls == t_nulls %}
                {# Avoid double-reporting when distinct already caught it #}
                {% set already_flagged = details | selectattr('model', 'equalto', model)
                                                 | selectattr('column', 'equalto', col)
                                                 | list | length > 0 %}
                {% if not already_flagged %}
                    {% set model_changed.val = true %}
                    {% do details.append({
                        'model': model, 'column': col, 'metric': 'checksum', 'severity': 'ERROR',
                        'base_val': 'hash_a', 'target_val': 'hash_b', 'delta': 'VALUES CHANGED'
                    }) %}
                {% endif %}
            {% endif %}

        {% endfor %}

        {% if model_changed.val %}
            {% do changed.append(model) %}
        {% else %}
            {% do unchanged.append(model) %}
        {% endif %}

    {% endif %}

    {% do log('L3 profiled ' ~ model ~ ' → changed=' ~ model_changed.val, info=true) %}

{% endfor %}

{% do return({
    'changed': changed, 'unchanged': unchanged,
    'details': details, 'row_count_details': row_count_details
}) %}
```

{% endmacro %}
