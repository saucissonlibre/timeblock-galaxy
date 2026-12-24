//! `histogram_quantile` / `exp_histogram_quantile` scalar UDFs over the histogram columns
//! `tmb-core` exposes.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Float64Array, ListArray};
use arrow::datatypes::{DataType, Float64Type, UInt64Type};
use datafusion::common::cast::{as_float64_array, as_int32_array, as_uint64_array};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{create_udf, ColumnarValue, Volatility};
use datafusion::prelude::SessionContext;
use tmb_core::{exp_histogram_quantile, histogram_quantile, ExpBuckets};

fn list_dt(elem: DataType) -> DataType {
    DataType::List(Arc::new(arrow::datatypes::Field::new("item", elem, true)))
}

/// Row-wise evaluation: scalar args broadcast, list args are per-row.
fn eval<F>(args: &[ColumnarValue], f: F) -> Result<ColumnarValue>
where
    F: Fn(usize, &[ArrayRef]) -> Result<Option<f64>>,
{
    let arrays = ColumnarValue::values_to_arrays(args)?;
    let n = arrays[0].len();
    let out: Result<Float64Array> = (0..n).map(|i| f(i, &arrays)).collect();
    Ok(ColumnarValue::Array(Arc::new(out?)))
}

fn list_at(arrays: &[ArrayRef], k: usize) -> Result<&ListArray> {
    Ok(arrays[k].as_list::<i32>())
}

/// Registers both quantile UDFs so SQL can compute `p50`/`p95`/`p99` directly over `.tmb`
/// histogram columns:
///
/// - `histogram_quantile(q, hist_bounds, hist_bucket_counts)`
/// - `exp_histogram_quantile(q, exp_scale, exp_zero_count, exp_zero_threshold, exp_pos_offset,
///   exp_pos_counts, exp_neg_offset, exp_neg_counts)`
pub fn register_histogram_udfs(ctx: &SessionContext) {
    ctx.register_udf(create_udf(
        "histogram_quantile",
        vec![DataType::Float64, list_dt(DataType::Float64), list_dt(DataType::UInt64)],
        DataType::Float64,
        Volatility::Immutable,
        Arc::new(|args| {
            let Some(_n) = args.iter().find_map(|a| match a {
                ColumnarValue::Array(a) => Some(a.len()),
                _ => None,
            }) else {
                // All-scalar call: any NULL argument -> NULL result.
                let arrays = ColumnarValue::values_to_arrays(args)?;
                if arrays.iter().any(|a| a.is_null(0)) {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Float64(None)));
                }
                let q = as_float64_array(&arrays[0])?.value(0);
                let bounds = arrays[1].as_list::<i32>();
                let counts = arrays[2].as_list::<i32>();
                let v = histogram_quantile(
                    q,
                    bounds.value(0).as_primitive::<Float64Type>().values(),
                    counts.value(0).as_primitive::<UInt64Type>().values(),
                );
                return Ok(ColumnarValue::Scalar(ScalarValue::Float64(v)));
            };
            eval(args, |i, arrays| {
                if arrays.iter().any(|a| a.is_null(i)) {
                    return Ok(None);
                }
                let q = as_float64_array(&arrays[0])?.value(i);
                let bounds = list_at(arrays, 1)?;
                let counts = list_at(arrays, 2)?;
                Ok(histogram_quantile(
                    q,
                    bounds.value(i).as_primitive::<Float64Type>().values(),
                    counts.value(i).as_primitive::<UInt64Type>().values(),
                ))
            })
        }),
    ));

    ctx.register_udf(create_udf(
        "exp_histogram_quantile",
        vec![
            DataType::Float64,
            DataType::Int32,
            DataType::UInt64,
            DataType::Float64,
            DataType::Int32,
            list_dt(DataType::UInt64),
            DataType::Int32,
            list_dt(DataType::UInt64),
        ],
        DataType::Float64,
        Volatility::Immutable,
        Arc::new(|args| {
            let Some(_n) = args.iter().find_map(|a| match a {
                ColumnarValue::Array(a) => Some(a.len()),
                _ => None,
            }) else {
                let arrays = ColumnarValue::values_to_arrays(args)?;
                if arrays.iter().any(|a| a.is_null(0)) {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Float64(None)));
                }
                let q = as_float64_array(&arrays[0])?.value(0);
                let scale = as_int32_array(&arrays[1])?.value(0);
                let zero_count = as_uint64_array(&arrays[2])?.value(0);
                let zero_threshold = as_float64_array(&arrays[3])?.value(0);
                let buckets = |k: usize| -> Result<ExpBuckets> {
                    Ok(ExpBuckets {
                        offset: as_int32_array(&arrays[k])?.value(0),
                        counts: arrays[k + 1].as_list::<i32>().value(0).as_primitive::<UInt64Type>().values().to_vec(),
                    })
                };
                let v = exp_histogram_quantile(q, scale, zero_count, zero_threshold, &buckets(4)?, &buckets(6)?);
                return Ok(ColumnarValue::Scalar(ScalarValue::Float64(v)));
            };
            eval(args, |i, arrays| {
                if arrays.iter().any(|a| a.is_null(i)) {
                    return Ok(None);
                }
                let q = as_float64_array(&arrays[0])?.value(i);
                let scale = as_int32_array(&arrays[1])?.value(i);
                let zero_count = as_uint64_array(&arrays[2])?.value(i);
                let zero_threshold = as_float64_array(&arrays[3])?.value(i);
                let buckets = |k: usize| -> Result<ExpBuckets> {
                    Ok(ExpBuckets {
                        offset: as_int32_array(&arrays[k])?.value(i),
                        counts: arrays[k + 1].as_list::<i32>().value(i).as_primitive::<UInt64Type>().values().to_vec(),
                    })
                };
                Ok(exp_histogram_quantile(q, scale, zero_count, zero_threshold, &buckets(4)?, &buckets(6)?))
            })
        }),
    ));
}
