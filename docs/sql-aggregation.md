# SQL aggregation

The SELECT pipeline is: FROM / INNER JOIN / ON, WHERE, grouping and
aggregation (if present), ORDER BY, projection, SELECT DISTINCT, OFFSET,
LIMIT. ORDER BY retains the existing column-reference-only syntax. With
SELECT DISTINCT its columns must be directly present in the projection.
Without ORDER BY, result order is unspecified.

## Results and nulls

| Expression | Nonempty input | Empty or all-null arguments |
| --- | --- | --- |
| `COUNT(*)` | Number of input rows, including rows containing nulls | 0 on empty input |
| `COUNT(expr)` | Number of non-null argument values | 0 |
| `COUNT(DISTINCT expr)` | Number of different non-null argument values | 0 |
| `SUM(expr)` | Numeric sum | NULL |
| `AVG(expr)` | Numeric sum divided by non-null argument count | NULL |
| `MIN(expr)` / `MAX(expr)` | Least / greatest non-null value (also supports text, CHAR, timestamps, and booleans) | NULL |
| `STDDEV(expr)` | Sample standard deviation, denominator `n - 1` | NULL, also NULL when `n = 1` |

All argument aggregates ignore null values. Argument expressions use the
existing scalar evaluator, including typed parameters, SQL NULL literals,
three-valued logic, null predicates, type errors, and short circuit rules.

A global aggregate (no GROUP BY) produces exactly one row even if WHERE,
ON, a contradictory access range, or an empty table produces no input.
GROUP BY produces no groups on empty input. A SELECT without FROM still
starts with the existing one-row input. OFFSET and LIMIT apply to aggregate
results, not their inputs. LIMIT 0 produces no output and does not execute
input or aggregate expressions, but name binding and validation still run.

GROUP BY and both DISTINCT forms use set equality: nulls compare equal to
nulls, floating signed zeros compare equal, and all NaNs form one set value.
Decimals compare by numeric value regardless of scale, and CHAR values
compare without trailing spaces, as in scalar ordering. Different Value type
families remain distinct (no implicit coercion for set keys). SELECT DISTINCT
deduplicates complete projected rows, including nulls. COUNT(DISTINCT expr)
drops nulls before deduplication.

## Types and numeric behavior

COUNT returns the current SQL Integer (`i32`), with a checked conversion;
counts exceeding that representation report numeric overflow. SUM preserves
its input numeric Value type (`Integer`, `UnsignedInteger`, `Float`, or
`Decimal`). Integer sums accumulate exactly in checked `i128` / `u128`, and
are checked again against the output type at finalization. Thus intermediate
totals may exceed the output range if the final total fits.

Decimal SUM and AVG accumulate exact checked `i128` coefficients, aligning
to the greatest non-null input scale without converting to floating point.
The total may exceed the 18-digit decimal result precision before
finalization. SUM preserves the input scale. AVG divides this wide total by
the non-null `u64` count, returning scale `max(input scale, 6)` and rounding
ties away from zero, consistent with scalar decimal division. Both return
a Decimal with maximum precision 18; accumulator or result overflow is an
error. Aggregate and scalar arithmetic metadata retain decimal types and
scales for expression folding.

AVG of other numeric types returns Float. Floating sums and averages
accumulate in `f64` and round to the current `f32` Float once on output.
STDDEV uses Welford's algorithm in `f64` and returns Float, including for
Decimal input; it is explicitly approximate. Floating non-finite arithmetic
follows the existing floating behavior. Use an explicit `FLOAT '1.0'`
literal when comparing a floating aggregate to a fractional constant.
Nonnumeric SUM/AVG/STDDEV inputs and mixed-type SUM/AVG or MIN/MAX inputs
are errors, not null results.

## Validation and errors

Every source column used outside an aggregate in an aggregate SELECT must
be grouped. An expression structurally matching a bound group key is valid;
scalar expressions composed from grouped columns and constants are also
valid. GROUP BY does not infer functional dependencies or invert arithmetic
expressions. These rules also apply to expanded SELECT wildcards and
ORDER BY columns.

Aggregates are permitted in projection expressions, not WHERE, ON, GROUP
BY, or mutation expressions. Nested aggregates are rejected. Only COUNT
accepts `*`, and DISTINCT inside an aggregate is supported only as
`COUNT(DISTINCT expr)` (not `COUNT(DISTINCT *)`). No HAVING, projection
aliases, aggregate ORDER BY expressions, or other SQL features are added.

Grouping/aggregation is blocking: input, argument, key, and finalization
errors fail execution before any result is returned, even with LIMIT 1.
Projection errors retain their existing row-error representation. SELECT
DISTINCT never deduplicates errors, and its OFFSET/LIMIT processing retains
the ordinary SELECT rules: discarded rows cannot hide errors, and execution
does not continue past the output limit. Existing scan selection, joins,
locking, transaction admission, and statement recovery are reused unchanged.

## Coverage and integration

`tests/query/cases/aggregation.test` covers the SQL pipeline and existing
integer/float behavior. `tests/query/cases/native_aggregates.test` uses typed
SQL declarations and literals to cover exact scaled decimal totals and averages,
cancellation after a wide intermediate total, result overflow, empty/all-null
inputs, rounding, native CHAR and timestamp grouping, DISTINCT, extrema, and
approximate decimal STDDEV. Executor unit tests exercise differing decimal
scales without assignment normalization.
`tests/query/cases/aggregate_parameters.test` covers bound aggregate arguments,
group keys, projection, NULL values, and placeholder-preserving labels using
the fixture DSL's optional `params` directive.

No storage or relational format changes are needed by this aggregation
implementation itself.
