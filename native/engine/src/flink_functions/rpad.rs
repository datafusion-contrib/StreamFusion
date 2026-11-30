use datafusion::logical_expr::ScalarUDF;

pub(crate) fn function() -> ScalarUDF {
    super::lpad::padding_function::<false>("flink_rpad")
}
