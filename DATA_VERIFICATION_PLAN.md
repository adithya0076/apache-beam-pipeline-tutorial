# Data Verification Plan — Beam Pipeline Data Loss Detection

## Objective
Verify that each of the 12 Apache Beam pipelines processes data correctly with **no unintended data loss or data inflation**. This plan defines the verification strategy, expected vs actual row counts, and shell commands to execute each check.

---

## Input Files

| File | Header | Data Rows | Format |
|------|--------|-----------|--------|
| `input/employees.txt` | `name,age,salary` | 1000 | CSV: string, int, double |
| `input/employee_events.txt` | `timestamp,employee_name,event_type,amount` | 16 | CSV: timestamp, string, string, double |

### Quick Verification
```bash
# Confirm input row counts
echo "employees.txt: $(tail -n +2 input/employees.txt | wc -l) data rows"
echo "employee_events.txt: $(tail -n +2 input/employee_events.txt | wc -l) data rows"
```

---

## Pipeline Verification Matrix

### Legend
- **1:1** — each input row produces exactly one output row (no filter)
- **1:N** — each input row can produce multiple output rows (FlatMap/expand)
- **N:1** — multiple input rows aggregate into fewer output rows (GROUP BY, Combine)
- **Filter** — subset of input rows based on condition
- **Partition** — splits input into groups, sum of all partitions must equal input

---

## Pipeline 1: StarterPipeline

| Property | Detail |
|----------|--------|
| Input | `employees.txt` (1000 rows) |
| Output | `output/processed_employees` |
| Transform | Parse → Filter (age >= 30) → Enrich |
| Type | **Filter** |

### Expected Count
```bash
tail -n +2 input/employees.txt | awk -F',' '$2 >= 30' | wc -l
```

### Verification
```bash
mvn -q exec:java -Dexec.mainClass="com.example.StarterPipeline" 2>/dev/null
EXPECTED=$(tail -n +2 input/employees.txt | awk -F',' '$2 >= 30' | wc -l)
ACTUAL=$(wc -l < output/processed_employees-00000-of-00001)
echo "StarterPipeline: expected=$EXPECTED actual=$ACTUAL $([ $EXPECTED -eq $ACTUAL ] && echo 'PASS' || echo 'FAIL')"
```

---

## Pipeline 2: MapTransformPipeline

| Property | Detail |
|----------|--------|
| Input | `employees.txt` (1000 rows) |
| Outputs | `output/map_expanded_data`, `output/map_enriched_salary` |
| Transform (expanded) | FlatMap — each employee produces 4 output lines |
| Transform (enriched) | 1:1 map — each employee produces 1 enriched line |
| Type | **1:N** (expanded), **1:1** (enriched) |

### Expected Counts
- `map_expanded_data`: 1000 × 4 = **4000** rows
- `map_enriched_salary`: **1000** rows

### Verification
```bash
mvn -q exec:java -Dexec.mainClass="com.example.MapTransformPipeline" 2>/dev/null
echo "map_expanded_data: expected=4000 actual=$(wc -l < output/map_expanded_data-00000-of-00001)"
echo "map_enriched_salary: expected=1000 actual=$(wc -l < output/map_enriched_salary-00000-of-00001)"
```

---

## Pipeline 3: FilterAndDistinctPipeline

| Property | Detail |
|----------|--------|
| Input | `employees.txt` (1000 rows) |
| Outputs | 4 output files |

| Output File | Filter Condition | Type |
|-------------|-----------------|------|
| `filter_high_salary` | `salary > 5000` | Filter |
| `filter_multi_condition` | `age >= 30 AND age <= 40 AND salary > 5000` | Filter |
| `filter_with_logging` | `salary >= 6000` | Filter |
| `distinct_employee_names` | Distinct names only | Deduplicate |
| `filter_distinct_names` | Name length > 5 chars (excl spaces) + Distinct | Filter + Deduplicate |

### Expected Counts
```bash
echo "filter_high_salary: $(tail -n +2 input/employees.txt | awk -F',' '$3 > 5000' | wc -l)"
echo "filter_multi_condition: $(tail -n +2 input/employees.txt | awk -F',' '$2 >= 30 && $2 <= 40 && $3 > 5000' | wc -l)"
echo "filter_with_logging: $(tail -n +2 input/employees.txt | awk -F',' '$3 >= 6000' | wc -l)"
echo "distinct_names: $(tail -n +2 input/employees.txt | awk -F',' '{print $1}' | sort -u | wc -l)"
echo "filter_distinct_names: $(tail -n +2 input/employees.txt | awk -F',' '{print $1}' | sort -u | awk '{gsub(/ /,"",$0); if(length($0)>5) print}' | wc -l)"
```

### Verification
```bash
mvn -q exec:java -Dexec.mainClass="com.example.FilterAndDistinctPipeline" 2>/dev/null
for f in filter_high_salary filter_multi_condition filter_with_logging distinct_employee_names filter_distinct_names; do
  echo "$f: $(wc -l < output/${f}-00000-of-00001) rows"
done
```

### Data Loss Risk
- **Distinct**: Duplicate names in the 1000-row dataset will be deduplicated. This is **intentional**, not data loss. Verify unique name count matches input.

---

## Pipeline 4: PartitionTransformPipeline

| Property | Detail |
|----------|--------|
| Input | `employees.txt` (1000 rows) |
| Outputs | 3 salary partitions + 3 age partitions + 4 round-robin partitions |

| Partition Set | Partitions | Rule |
|--------------|------------|------|
| Salary | junior (`<5000`), mid (`5000-7000`), senior (`>7000`) | Sum must = 1000 |
| Age | young (`<30`), mid-career (`30-40`), senior (`>40`) | Sum must = 1000 |
| Round-Robin | 4 buckets by `name.hashCode() % 4` | Sum must = 1000 |

### Critical Check — No Data Loss in Partitions
The sum of all partition output rows **MUST equal** the total input rows (1000).

### Verification
```bash
mvn -q exec:java -Dexec.mainClass="com.example.PartitionTransformPipeline" 2>/dev/null

echo "=== Salary Partitions ==="
JUNIOR=$(wc -l < output/partition_salary_junior-00000-of-00001)
MID=$(wc -l < output/partition_salary_mid-00000-of-00001)
SENIOR=$(wc -l < output/partition_salary_senior-00000-of-00001)
TOTAL=$((JUNIOR + MID + SENIOR))
echo "junior=$JUNIOR mid=$MID senior=$SENIOR total=$TOTAL $([ $TOTAL -eq 1000 ] && echo 'PASS' || echo 'FAIL')"

echo "=== Age Partitions ==="
YOUNG=$(wc -l < output/partition_age_young-00000-of-00001)
MIDAGE=$(wc -l < output/partition_age_midcareer-00000-of-00001)
SENIORAGE=$(wc -l < output/partition_age_senior-00000-of-00001)
TOTAL=$((YOUNG + MIDAGE + SENIORAGE))
echo "young=$YOUNG mid=$MIDAGE senior=$SENIORAGE total=$TOTAL $([ $TOTAL -eq 1000 ] && echo 'PASS' || echo 'FAIL')"

echo "=== Round-Robin Partitions ==="
SUM=0
for i in 0 1 2 3; do
  COUNT=$(wc -l < output/partition_rr_${i}-00000-of-00001)
  echo "partition_$i=$COUNT"
  SUM=$((SUM + COUNT))
done
echo "total=$SUM $([ $SUM -eq 1000 ] && echo 'PASS' || echo 'FAIL')"
```

### Data Loss Risk
- **Boundary conditions**: Verify employees at exact boundaries (salary=5000, salary=7000, age=30, age=40) are not lost between partitions. Check partition boundary logic:
  - Salary: `<5000` vs `<=7000` vs `>7000` — employee with salary=5000 goes to MID, salary=7000 goes to MID
  - Age: `<30` vs `<=40` vs `>40` — employee with age=30 goes to MID, age=40 goes to MID

---

## Pipeline 5: CombineTransformPipeline

| Property | Detail |
|----------|--------|
| Input | `employees.txt` (1000 rows) |
| Outputs | 3 output files (aggregations) |

| Output File | Type | Expected Rows |
|-------------|------|---------------|
| `combine_sum_per_department` | Combine.perKey (sum by dept) | 3 (Operations, Engineering, Management) |
| `combine_avg_per_department` | Combine.perKey (avg by dept) | 3 |
| `combine_complex_stats` | GroupByKey + manual stats | 3 |

### Verification
```bash
mvn -q exec:java -Dexec.mainClass="com.example.CombineTransformPipeline" 2>/dev/null

echo "=== Aggregation Output ==="
for f in combine_sum_per_department combine_avg_per_department combine_complex_stats; do
  echo "$f: $(wc -l < output/${f}-00000-of-00001) rows"
done

echo "=== Cross-validate: Sum of dept sums must equal total salary ==="
TOTAL_SALARY=$(tail -n +2 input/employees.txt | awk -F',' '{s+=$3} END {printf "%.2f", s}')
echo "Total salary from input: $TOTAL_SALARY"
cat output/combine_sum_per_department-00000-of-00001
```

### Data Loss Risk
- **N:1 aggregation** — no data loss expected, but verify that total salary across all departments matches the sum of all salaries in input.
- Department assignment uses same thresholds as other pipelines: `<5000` → Operations, `<6500` → Engineering, else → Management.

---

## Pipeline 6: JoinTransformPipeline

| Property | Detail |
|----------|--------|
| Input | `employees.txt` (1000 rows) |
| Outputs | 3 output files |

| Output File | Type | Expected Rows |
|-------------|------|---------------|
| `join_employees_by_dept` | GroupByKey by dept | 3 (one per dept) |
| `join_enriched_age_salary` | 1:1 map (enrich with age group) | **1000** |
| `join_dept_counts` | GroupByKey + count | 3 |

### Verification
```bash
mvn -q exec:java -Dexec.mainClass="com.example.JoinTransformPipeline" 2>/dev/null
echo "join_employees_by_dept: $(wc -l < output/join_employees_by_dept-00000-of-00001) rows (expected: 3)"
echo "join_enriched_age_salary: $(wc -l < output/join_enriched_age_salary-00000-of-00001) rows (expected: 1000)"
echo "join_dept_counts: $(wc -l < output/join_dept_counts-00000-of-00001) rows (expected: 3)"
```

### Data Loss Risk
- `join_enriched_age_salary` is a 1:1 map — must produce exactly 1000 rows.
- `join_employees_by_dept` aggregates employees into 3 department groups. Verify that the sum of employee counts reported in output equals 1000.

---

## Pipeline 7: AdvancedETLPipeline

| Property | Detail |
|----------|--------|
| Input | `employees.txt` (1000 rows) |
| Output | `output/salary_stats` |
| Transform | Parse → Extract age group + salary → GroupByKey → Aggregate |
| Type | **N:1** |

### Expected Count
3 rows (one per age group: `<30`, `30-40`, `40+`)

### Verification
```bash
mvn -q exec:java -Dexec.mainClass="com.example.AdvancedETLPipeline" 2>/dev/null
echo "salary_stats: $(wc -l < output/salary_stats-00000-of-00001) rows (expected: 3)"

# Cross-validate totals
echo "=== Input age group counts ==="
tail -n +2 input/employees.txt | awk -F',' '{
  if ($2<30) print "YOUNG"
  else if ($2<40) print "MID"
  else print "SENIOR"
}' | sort | uniq -c
```

---

## Pipeline 8: AdvancedStatsTransformPipeline

| Property | Detail |
|----------|--------|
| Input | `employees.txt` (1000 rows) |
| Outputs | 4 output files |

| Output File | Type | Expected |
|-------------|------|----------|
| `count_by_age_group` | Count.perElement | 3 rows |
| `top_earners` | Top.of(3) | 3 rows |
| `top_per_age_group` | Top.perKey(2) | 3 rows (2 employees each) |
| `flatten_labeled_employees` | Split → Label → Flatten | **1000** rows |

### Critical Check — Flatten Must Preserve All Data
The Flatten operation splits employees into YOUNG/MID/SENIOR, labels them, and flattens back. Output must equal 1000.

### Verification
```bash
mvn -q exec:java -Dexec.mainClass="com.example.AdvancedStatsTransformPipeline" 2>/dev/null
echo "count_by_age_group: $(wc -l < output/count_by_age_group-00000-of-00001) rows (expected: 3)"
echo "top_earners: $(wc -l < output/top_earners-00000-of-00001) rows (expected: 3)"
echo "top_per_age_group: $(wc -l < output/top_per_age_group-00000-of-00001) rows (expected: 3)"
echo "flatten_labeled: $(wc -l < output/flatten_labeled_employees-00000-of-00001) rows (expected: 1000)"

# Verify age group counts sum to 1000
echo "=== Age group count validation ==="
cat output/count_by_age_group-00000-of-00001
```

---

## Pipeline 9: BeamSQLPipeline

| Property | Detail |
|----------|--------|
| Input | `employees.txt` (1000 rows) |
| Outputs | 6 output files |

| Output File | SQL Query | Type | Expected |
|-------------|-----------|------|----------|
| `sql_high_earners` | `WHERE salary >= 5000` | Filter | `awk '$3>=5000'` |
| `sql_annual_salary` | `WHERE age > 30` + computed column | Filter | `awk '$2>30'` |
| `sql_age_group_stats` | `GROUP BY age_group` with COUNT/SUM/AVG/MIN/MAX | N:1 | 3 rows |
| `sql_having_high_avg` | `GROUP BY ... HAVING AVG(salary) > 5000` | N:1 + filter | <= 3 rows |
| `sql_join_emp_dept` | `JOIN ON e.name = d.name` | JOIN | See below |
| `sql_dept_summary` | `JOIN + GROUP BY department` | JOIN + N:1 | 3 rows |

### Known Issue: JOIN Inflation Due to Duplicate Names
The dataset has **41 duplicate names** (38 appearing 2x, 3 appearing 3x). The `JOIN ON name` creates a cartesian product per name:
- Unique names: 1 × 1 = 1 row each
- 2-occurrence names: 2 × 2 = 4 rows each
- 3-occurrence names: 3 × 3 = 9 rows each

**Expected JOIN rows** = sum of (count²) per name group.

### Verification
```bash
mvn -q exec:java -Dexec.mainClass="com.example.BeamSQLPipeline" 2>/dev/null

echo "=== Filter Queries ==="
EXPECTED_EX1=$(tail -n +2 input/employees.txt | awk -F',' '$3 >= 5000' | wc -l)
ACTUAL_EX1=$(wc -l < output/sql_high_earners-00000-of-00001)
echo "sql_high_earners: expected=$EXPECTED_EX1 actual=$ACTUAL_EX1 $([ $EXPECTED_EX1 -eq $ACTUAL_EX1 ] && echo 'PASS' || echo 'FAIL')"

EXPECTED_EX2=$(tail -n +2 input/employees.txt | awk -F',' '$2 > 30' | wc -l)
ACTUAL_EX2=$(wc -l < output/sql_annual_salary-00000-of-00001)
echo "sql_annual_salary: expected=$EXPECTED_EX2 actual=$ACTUAL_EX2 $([ $EXPECTED_EX2 -eq $ACTUAL_EX2 ] && echo 'PASS' || echo 'FAIL')"

echo "=== Aggregation Queries ==="
echo "sql_age_group_stats: $(wc -l < output/sql_age_group_stats-00000-of-00001) rows (expected: 3)"
echo "sql_having_high_avg: $(wc -l < output/sql_having_high_avg-00000-of-00001) rows (expected: <= 3)"

echo "=== Age group count sum validation ==="
cat output/sql_age_group_stats-00000-of-00001

echo "=== JOIN Queries ==="
EXPECTED_JOIN=$(tail -n +2 input/employees.txt | awk -F',' '{print $1}' | sort | uniq -c | awk '{total += ($1 * $1)} END {print total}')
ACTUAL_JOIN=$(wc -l < output/sql_join_emp_dept-00000-of-00001)
echo "sql_join_emp_dept: expected=$EXPECTED_JOIN actual=$ACTUAL_JOIN $([ $EXPECTED_JOIN -eq $ACTUAL_JOIN ] && echo 'PASS (inflated due to dup names)' || echo 'FAIL')"
echo "sql_dept_summary: $(wc -l < output/sql_dept_summary-00000-of-00001) rows (expected: 3)"

echo "=== Duplicate name analysis ==="
echo "Unique names: $(tail -n +2 input/employees.txt | awk -F',' '{print $1}' | sort -u | wc -l)"
echo "Duplicate names: $(tail -n +2 input/employees.txt | awk -F',' '{print $1}' | sort | uniq -c | awk '$1 > 1' | wc -l)"
```

### Remediation for JOIN Inflation
To fix the JOIN inflation, add a unique `employee_id` column to the schema and JOIN on that instead of `name`.

---

## Pipeline 10: ExecutionConceptsPipeline

| Property | Detail |
|----------|--------|
| Input | `input/employee_events.txt` (16 rows, configurable via `--inputFile`) |
| Output | `output/exec_processed_events` (configurable via `--outputPrefix`) |
| Transform | Parse with lifecycle logging → Metrics tracking → Output |
| Filter | `amount >= minAmount` (default: 0.0 — no filter) |
| Type | **1:1** (with default options) |

### Verification
```bash
mvn -q exec:java -Dexec.mainClass="com.example.ExecutionConceptsPipeline" 2>/dev/null
EXPECTED=16
ACTUAL=$(wc -l < output/exec_processed_events-00000-of-00001)
echo "exec_processed_events: expected=$EXPECTED actual=$ACTUAL $([ $EXPECTED -eq $ACTUAL ] && echo 'PASS' || echo 'FAIL')"
```

### Data Loss Risk
- If `--minAmount` is set to a value > 0, rows with amount below threshold will be filtered. Verify the filter condition in `LifecycleDemoDoFn`.

---

## Pipeline 11: EventTimePipeline

| Property | Detail |
|----------|--------|
| Input | `input/employee_events.txt` (16 rows) |
| Outputs | 3 output files |

| Output File | Type | Expected |
|-------------|------|----------|
| `event_time_stamped` | 1:1 (assign timestamps, log) | 16 |
| `event_time_comparison` | 1:1 (compare event vs processing time) | 16 |
| `event_time_aware_logic` | 1:1 (classify by time period) | 16 |

### Verification
```bash
mvn -q exec:java -Dexec.mainClass="com.example.EventTimePipeline" 2>/dev/null
for f in event_time_stamped event_time_comparison event_time_aware_logic; do
  ACTUAL=$(wc -l < output/${f}-00000-of-00001)
  echo "$f: expected=16 actual=$ACTUAL $([ $ACTUAL -eq 16 ] && echo 'PASS' || echo 'FAIL')"
done
```

---

## Pipeline 12: WindowingTriggersPipeline

| Property | Detail |
|----------|--------|
| Input | `input/employee_events.txt` (16 rows) |
| Outputs | 5 output files |

| Output File | Window Type | Type | Notes |
|-------------|-------------|------|-------|
| `window_fixed` | FixedWindows (30 min) | N:1 per window | Sum per eventType per window |
| `window_sliding` | SlidingWindows (60min/30min) | N:M (overlap) | Each event in multiple windows |
| `window_session` | Sessions (20 min gap) | N:1 per session | Per-employee sessions |
| `window_triggered` | Fixed + Trigger (discarding) | N:1 | Early firings possible |
| `window_accumulating` | Fixed + Trigger (accumulating) | N:1 | Panes include all prior data |

### Verification
```bash
mvn -q exec:java -Dexec.mainClass="com.example.WindowingTriggersPipeline" 2>/dev/null

echo "=== Window Output Row Counts ==="
for f in window_fixed window_sliding window_session window_triggered window_accumulating; do
  echo "$f: $(wc -l < output/${f}-00000-of-00001) rows"
done
```

### Data Loss Checks
1. **Fixed Windows**: Total amount across all windows must equal total amount from input (per eventType)
2. **Sliding Windows**: Each event appears in multiple windows — row count > fixed window count is expected
3. **Session Windows**: Verify that the sum of event counts across all sessions equals 16
4. **Triggered/Accumulating**: Row count may differ from fixed due to trigger firings

### Cross-Validation
```bash
echo "=== Input totals by event type ==="
tail -n +2 input/employee_events.txt | awk -F',' '{type[$3]+=$4} END {for(t in type) printf "%s: %.2f\n", t, type[t]}'

echo "=== Fixed window totals by event type ==="
cat output/window_fixed-00000-of-00001

echo "=== Session window total event count (must = 16) ==="
grep -oP 'EVENTS=\d+' output/window_session-00000-of-00001 | awk -F= '{s+=$2} END {print "Total events across sessions: " s}'
```

---

## Full Automated Verification Script

Run all pipelines and verify all outputs in one go:

```bash
#!/bin/bash
set -e

PASS=0
FAIL=0

check() {
  local name=$1 expected=$2 actual=$3
  if [ "$expected" -eq "$actual" ] 2>/dev/null; then
    echo "  PASS: $name (expected=$expected, actual=$actual)"
    PASS=$((PASS + 1))
  else
    echo "  FAIL: $name (expected=$expected, actual=$actual)"
    FAIL=$((FAIL + 1))
  fi
}

echo "=========================================="
echo " Running All Pipeline Verifications"
echo "=========================================="

# --- Pipeline 1: StarterPipeline ---
echo ""
echo "[1/12] StarterPipeline"
mvn -q exec:java -Dexec.mainClass="com.example.StarterPipeline" 2>/dev/null
EXP=$(tail -n +2 input/employees.txt | awk -F',' '$2 >= 30' | wc -l)
ACT=$(wc -l < output/processed_employees-00000-of-00001)
check "processed_employees" $EXP $ACT

# --- Pipeline 2: MapTransformPipeline ---
echo ""
echo "[2/12] MapTransformPipeline"
mvn -q exec:java -Dexec.mainClass="com.example.MapTransformPipeline" 2>/dev/null
check "map_expanded_data" 4000 $(wc -l < output/map_expanded_data-00000-of-00001)
check "map_enriched_salary" 1000 $(wc -l < output/map_enriched_salary-00000-of-00001)

# --- Pipeline 3: FilterAndDistinctPipeline ---
echo ""
echo "[3/12] FilterAndDistinctPipeline"
mvn -q exec:java -Dexec.mainClass="com.example.FilterAndDistinctPipeline" 2>/dev/null
check "filter_high_salary" $(tail -n +2 input/employees.txt | awk -F',' '$3 > 5000' | wc -l) $(wc -l < output/filter_high_salary-00000-of-00001)
check "filter_multi_condition" $(tail -n +2 input/employees.txt | awk -F',' '$2 >= 30 && $2 <= 40 && $3 > 5000' | wc -l) $(wc -l < output/filter_multi_condition-00000-of-00001)
check "filter_with_logging" $(tail -n +2 input/employees.txt | awk -F',' '$3 >= 6000' | wc -l) $(wc -l < output/filter_with_logging-00000-of-00001)
check "distinct_names" $(tail -n +2 input/employees.txt | awk -F',' '{print $1}' | sort -u | wc -l) $(wc -l < output/distinct_employee_names-00000-of-00001)

# --- Pipeline 4: PartitionTransformPipeline ---
echo ""
echo "[4/12] PartitionTransformPipeline"
mvn -q exec:java -Dexec.mainClass="com.example.PartitionTransformPipeline" 2>/dev/null
SAL_TOTAL=0
for f in partition_salary_junior partition_salary_mid partition_salary_senior; do
  SAL_TOTAL=$((SAL_TOTAL + $(wc -l < output/${f}-00000-of-00001)))
done
check "salary_partitions_sum" 1000 $SAL_TOTAL

AGE_TOTAL=0
for f in partition_age_young partition_age_midcareer partition_age_senior; do
  AGE_TOTAL=$((AGE_TOTAL + $(wc -l < output/${f}-00000-of-00001)))
done
check "age_partitions_sum" 1000 $AGE_TOTAL

RR_TOTAL=0
for i in 0 1 2 3; do
  RR_TOTAL=$((RR_TOTAL + $(wc -l < output/partition_rr_${i}-00000-of-00001)))
done
check "roundrobin_partitions_sum" 1000 $RR_TOTAL

# --- Pipeline 5: CombineTransformPipeline ---
echo ""
echo "[5/12] CombineTransformPipeline"
mvn -q exec:java -Dexec.mainClass="com.example.CombineTransformPipeline" 2>/dev/null
check "combine_sum_per_dept" 3 $(wc -l < output/combine_sum_per_department-00000-of-00001)
check "combine_avg_per_dept" 3 $(wc -l < output/combine_avg_per_department-00000-of-00001)
check "combine_complex_stats" 3 $(wc -l < output/combine_complex_stats-00000-of-00001)

# --- Pipeline 6: JoinTransformPipeline ---
echo ""
echo "[6/12] JoinTransformPipeline"
mvn -q exec:java -Dexec.mainClass="com.example.JoinTransformPipeline" 2>/dev/null
check "join_employees_by_dept" 3 $(wc -l < output/join_employees_by_dept-00000-of-00001)
check "join_enriched_age_salary" 1000 $(wc -l < output/join_enriched_age_salary-00000-of-00001)
check "join_dept_counts" 3 $(wc -l < output/join_dept_counts-00000-of-00001)

# --- Pipeline 7: AdvancedETLPipeline ---
echo ""
echo "[7/12] AdvancedETLPipeline"
mvn -q exec:java -Dexec.mainClass="com.example.AdvancedETLPipeline" 2>/dev/null
check "salary_stats" 3 $(wc -l < output/salary_stats-00000-of-00001)

# --- Pipeline 8: AdvancedStatsTransformPipeline ---
echo ""
echo "[8/12] AdvancedStatsTransformPipeline"
mvn -q exec:java -Dexec.mainClass="com.example.AdvancedStatsTransformPipeline" 2>/dev/null
check "count_by_age_group" 3 $(wc -l < output/count_by_age_group-00000-of-00001)
check "top_earners" 3 $(wc -l < output/top_earners-00000-of-00001)
check "top_per_age_group" 3 $(wc -l < output/top_per_age_group-00000-of-00001)
check "flatten_labeled" 1000 $(wc -l < output/flatten_labeled_employees-00000-of-00001)

# --- Pipeline 9: BeamSQLPipeline ---
echo ""
echo "[9/12] BeamSQLPipeline"
mvn -q exec:java -Dexec.mainClass="com.example.BeamSQLPipeline" 2>/dev/null
check "sql_high_earners" $(tail -n +2 input/employees.txt | awk -F',' '$3 >= 5000' | wc -l) $(wc -l < output/sql_high_earners-00000-of-00001)
check "sql_annual_salary" $(tail -n +2 input/employees.txt | awk -F',' '$2 > 30' | wc -l) $(wc -l < output/sql_annual_salary-00000-of-00001)
check "sql_age_group_stats" 3 $(wc -l < output/sql_age_group_stats-00000-of-00001)
EXP_JOIN=$(tail -n +2 input/employees.txt | awk -F',' '{print $1}' | sort | uniq -c | awk '{t+=($1*$1)} END{print t}')
check "sql_join_emp_dept" $EXP_JOIN $(wc -l < output/sql_join_emp_dept-00000-of-00001)
check "sql_dept_summary" 3 $(wc -l < output/sql_dept_summary-00000-of-00001)

# --- Pipeline 10: ExecutionConceptsPipeline ---
echo ""
echo "[10/12] ExecutionConceptsPipeline"
mvn -q exec:java -Dexec.mainClass="com.example.ExecutionConceptsPipeline" 2>/dev/null
check "exec_processed_events" 16 $(wc -l < output/exec_processed_events-00000-of-00001)

# --- Pipeline 11: EventTimePipeline ---
echo ""
echo "[11/12] EventTimePipeline"
mvn -q exec:java -Dexec.mainClass="com.example.EventTimePipeline" 2>/dev/null
check "event_time_stamped" 16 $(wc -l < output/event_time_stamped-00000-of-00001)
check "event_time_comparison" 16 $(wc -l < output/event_time_comparison-00000-of-00001)
check "event_time_aware_logic" 16 $(wc -l < output/event_time_aware_logic-00000-of-00001)

# --- Pipeline 12: WindowingTriggersPipeline ---
echo ""
echo "[12/12] WindowingTriggersPipeline"
mvn -q exec:java -Dexec.mainClass="com.example.WindowingTriggersPipeline" 2>/dev/null
SESSION_EVENTS=$(grep -oP 'EVENTS=\d+' output/window_session-00000-of-00001 | awk -F= '{s+=$2} END{print s}')
check "session_window_total_events" 16 $SESSION_EVENTS

echo ""
echo "=========================================="
echo " Results: $PASS passed, $FAIL failed"
echo "=========================================="
```

---

## Known Issues & Risks Summary

| Pipeline | Issue | Severity | Root Cause |
|----------|-------|----------|------------|
| BeamSQLPipeline (Ex5, Ex6) | JOIN inflates rows (1094 instead of 1000) | Medium | 41 duplicate names in 1000-row dataset, JOIN on non-unique `name` column |
| FilterAndDistinctPipeline | Distinct reduces rows | Expected | Intentional deduplication of 44 duplicate names |
| MapTransformPipeline | FlatMap produces 4x rows | Expected | Intentional 1:N expansion (4 output lines per employee) |
| WindowingTriggersPipeline | Sliding windows produce more rows than fixed | Expected | Each event appears in overlapping windows |
| WindowingTriggersPipeline | Triggered/Accumulating may differ from fixed | Expected | Trigger firings emit early/accumulated panes |

---

## Recommended Fixes

1. **BeamSQLPipeline JOIN**: Add `employee_id` (row number) column to schema to ensure unique JOIN keys
2. **Input data**: Either ensure unique names or document that duplicate names are intentional test data
3. **Partition boundaries**: Add boundary-value test cases (salary exactly 5000, 7000; age exactly 30, 40) to verify no off-by-one data loss
